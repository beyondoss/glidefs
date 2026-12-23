#![allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap, clippy::cast_sign_loss)]
/// tar-to-ext4 conversion.
///
/// Ported from: github.com/Microsoft/hcsshim/ext4/tar2ext4
///
/// Iterates tar entries and maps them to ext4 writer operations.
/// Handles OCI whiteout entries for multi-layer merges, extracts PAX
/// xattr records, and handles all standard entry types.
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::iter::successors;
use std::io::{self, Read, Seek, SeekFrom, Write};

use crate::format;
use crate::writer::{File, FsSink, Writer, WriterOption, clean_path};

const WHITEOUT_PREFIX: &str = ".wh.";
const OPAQUE_WHITEOUT: &str = ".wh..wh..opq";
/// overlayfs marks an opaque directory with this xattr (value `"y"`).
const OVERLAY_OPAQUE_XATTR: &str = "trusted.overlay.opaque";

/// Options for tar-to-ext4 conversion.
#[derive(Default)]
pub struct ConvertOptions {
    pub convert_backslash: bool,
    pub writer_options: Vec<WriterOption>,
}

/// Convert a tar stream into a compact ext4 filesystem image.
///
/// Reads tar entries from `tar_reader`, writes ext4 to `output`.
/// The output must be seekable (e.g., a file or `Cursor<Vec<u8>>`).
pub fn convert_tar_to_ext4<R: Read, W: Read + Write + Seek>(
    tar_reader: R,
    output: W,
    options: &ConvertOptions,
) -> io::Result<W> {
    let mut archive = tar::Archive::new(tar_reader);
    let mut fs = Writer::new(output, &options.writer_options);

    for entry_result in archive.entries()? {
        let mut entry = entry_result?;
        // Whiteouts delete from lower layers, and there are none here.
        let Some(Change::Node { path, link }) = read_entry(&entry, options)? else {
            continue;
        };

        fs.make_parents(&path)?;
        write_tar_entry_with_pax(&mut fs, &mut entry, &path, &link)?;
    }

    fs.close()
}

/// Convert multiple OCI layers into a single ext4 filesystem.
///
/// `layers` must be in bottom-to-top order (layer 0 = base, last = topmost).
/// Each reader must be a seekable, decompressed tar stream (e.g., a temp file).
/// The merge respects OCI whiteout semantics: `.wh.<name>` deletes a file,
/// `.wh..wh..opq` deletes all lower-layer entries in a directory.
pub fn convert_oci_layers_to_ext4<R, W>(
    layers: &mut [R],
    output: W,
    options: &ConvertOptions,
) -> io::Result<W>
where
    R: Read + Seek,
    W: Read + Write + Seek,
{
    Ok(convert_oci_layers_to_ext4_with_boot_blocks(layers, output, options)?.0)
}

/// Like [`convert_oci_layers_to_ext4`] but also returns the byte ranges
/// `(device_offset, len)` where the [`WriterOption::PriorityOrder`](crate::writer::WriterOption)
/// files' data was placed — the boot working set's physical layout. ext4 cannot
/// reorder it into a contiguous prefix (unlike EROFS), so the server warms these
/// scattered ranges precisely at device open. Empty when no priority paths were
/// given. Map to device block indices and store as the base's boot set.
pub fn convert_oci_layers_to_ext4_with_boot_blocks<R, W>(
    layers: &mut [R],
    output: W,
    options: &ConvertOptions,
) -> io::Result<(W, Vec<(u64, u64)>)>
where
    R: Read + Seek,
    W: Read + Write + Seek,
{
    let mut fs = Writer::new(output, &options.writer_options);
    merge_layers(layers, &mut fs, options)?;
    fs.close_with_boot_blocks()
}

/// Merge multiple OCI layers into a single **EROFS** filesystem image.
///
/// Identical overlay semantics to [`convert_oci_layers_to_ext4`] (bottom-to-top,
/// higher layers win, `.wh.` deletes, `.wh..wh..opq` makes a dir opaque) but
/// emits the read-only EROFS format GlideFS serves as a daemonless block device.
pub fn convert_oci_layers_to_erofs<R, W>(
    layers: &mut [R],
    output: W,
    options: &ConvertOptions,
) -> io::Result<W>
where
    R: Read + Seek,
    W: Read + Write + Seek,
{
    Ok(convert_oci_layers_to_erofs_with_prefetch(layers, output, options)?.0)
}

/// Like [`convert_oci_layers_to_erofs`] but also returns the **prefetch length**
/// — the leading byte extent `[0, len)` covering the metadata region plus the
/// contiguous priority data run (0 when no
/// [`WriterOption::PriorityOrder`](crate::writer::WriterOption) was given).
/// Persist this in the volume manifest so the server warms the priority region
/// on open.
pub fn convert_oci_layers_to_erofs_with_prefetch<R, W>(
    layers: &mut [R],
    output: W,
    options: &ConvertOptions,
) -> io::Result<(W, u64)>
where
    R: Read + Seek,
    W: Read + Write + Seek,
{
    let mut fs = crate::erofs::Writer::new(output, &options.writer_options);
    merge_layers(layers, &mut fs, options)?;
    fs.close_with_prefetch()
}

/// Drive the OCI whiteout-aware merge into any [`FsSink`] (ext4 or EROFS).
fn merge_layers<R, S>(layers: &mut [R], fs: &mut S, options: &ConvertOptions) -> io::Result<()>
where
    R: Read + Seek,
    S: FsSink,
{
    if layers.is_empty() {
        return Ok(());
    }
    // Phase 1: what each layer hides, and what each hardlink names.
    let merge = scan_layers(layers, options)?;
    // Phase 2: reset all readers.
    for layer in layers.iter_mut() {
        layer.seek(SeekFrom::Start(0))?;
    }
    // Phase 3: stream entries bottom-to-top into the sink.
    for (layer_idx, layer) in layers.iter_mut().enumerate() {
        write_layer_entries(fs, layer, layer_idx, &merge, options)?;
    }
    Ok(())
}

/// Convert a single OCI layer into an ext4 image that is a valid **overlayfs
/// lower layer** — i.e. layers *survive* instead of being flattened.
///
/// Unlike [`convert_oci_layers_to_ext4`], this does not merge or drop deletion
/// markers. Instead it translates OCI whiteouts to the on-disk form overlayfs
/// understands, so the resulting images can be stacked at runtime:
///   - `.wh.<name>`        → a character device `0,0` at `<dir>/<name>`
///   - `.wh..wh..opq`      → `trusted.overlay.opaque=y` xattr on `<dir>`
///
/// The output is deterministic for a fixed UUID, so the same layer (addressed
/// by its digest) always yields byte-identical ext4 — which is what makes
/// shared layers dedup across images.
///
/// `layer` must be a seekable decompressed tar stream (two passes: one to find
/// opaque directories, one to write).
pub fn convert_layer_to_ext4<R, W>(
    layer: R,
    output: W,
    options: &ConvertOptions,
) -> io::Result<W>
where
    R: Read + Seek,
    W: Read + Write + Seek,
{
    let mut fs = Writer::new(output, &options.writer_options);
    write_single_layer(layer, &mut fs, options)?;
    fs.close()
}

/// EROFS variant of [`convert_layer_to_ext4`]: emit a single OCI layer as an
/// overlay-preserving, deterministic **EROFS** image — the per-layer blob form
/// that is byte-identical across images and therefore dedups in storage.
pub fn convert_layer_to_erofs<R, W>(
    layer: R,
    output: W,
    options: &ConvertOptions,
) -> io::Result<W>
where
    R: Read + Seek,
    W: Read + Write + Seek,
{
    let mut fs = crate::erofs::Writer::new(output, &options.writer_options);
    write_single_layer(layer, &mut fs, options)?;
    fs.close()
}

/// Shared body: write one OCI layer into `fs`, its markers in overlayfs form
/// (`.wh.<f>` → char-device 0,0; `.wh..wh..opq` → `trusted.overlay.opaque=y`).
fn write_single_layer<R, S>(mut layer: R, fs: &mut S, options: &ConvertOptions) -> io::Result<()>
where
    R: Read + Seek,
    S: FsSink,
{
    // Pass 1: the markers, which need the whole layer: the writer is forward-only, so an opaque directory is stamped when it is created.
    let mut overlay = read_overlay(&mut layer, options)?;
    layer.seek(SeekFrom::Start(0))?;

    let opaque_xattr = BTreeMap::from([(OVERLAY_OPAQUE_XATTR.to_string(), b"y".to_vec())]);
    let mut unwritten = overlay.opaque.clone();

    let mut archive = tar::Archive::new(&mut layer);
    for entry_result in archive.entries()? {
        let mut entry = entry_result?;
        let Some(Change::Node { path, link }) = read_entry(&entry, options)? else {
            continue;
        };
        fs.make_parents(&path)?;
        if entry.header().entry_type() == tar::EntryType::Directory && overlay.opaque.contains(&path) {
            write_tar_entry_inner(fs, &mut entry, &path, &link, &opaque_xattr)?;
            unwritten.remove(&path);
        } else {
            write_tar_entry_with_pax(fs, &mut entry, &path, &link)?;
        }
    }

    for path in std::mem::take(&mut overlay.whiteouts) {
        fs.make_parents(&path)?;
        // rdev 0,0 (devmajor/devminor default to 0)
        fs.create(&path, &File { mode: format::S_IFCHR, ..Default::default() })?;
    }
    // Opaque directories with no entry of their own.
    for dir in unwritten {
        fs.make_parents(&dir)?;
        fs.create(&dir, &File { mode: format::S_IFDIR | 0o755, xattrs: opaque_xattr.clone(), ..Default::default() })?;
    }

    Ok(())
}

/// The markers one layer leaves in its overlayfs form.
struct Overlay {
    /// Paths deleted from lower layers: character devices 0,0.
    whiteouts: BTreeSet<String>,
    /// Directories that hide what lower layers have in them.
    opaque: BTreeSet<String>,
}

/// The merge rule for a layer that stays a layer: its markers hide lower layers only, so its own entry at a marked path wins (a
/// directory there is opaque, anything else hides the lower one by itself), and a marker under a path the layer deletes, replaces by a
/// non-directory or makes opaque says nothing more.
fn read_overlay<R: Read + Seek>(layer: &mut R, options: &ConvertOptions) -> io::Result<Overlay> {
    layer.seek(SeekFrom::Start(0))?;
    // path → whether the layer has a directory there, by its own entry or an entry under it.
    let mut is_dir: HashMap<String, bool> = HashMap::new();
    let (mut whiteouts, mut opaques) = (BTreeSet::new(), BTreeSet::new());
    for entry_result in tar::Archive::new(layer).entries()? {
        let entry = entry_result?;
        match read_entry(&entry, options)? {
            Some(Change::Node { path, .. }) => {
                for dir in successors(parent(&path), |dir| parent(dir)) {
                    is_dir.entry(dir.to_string()).or_insert(true);
                }
                is_dir.insert(path, entry.header().entry_type() == tar::EntryType::Directory);
            }
            Some(Change::Whiteout { path }) => {
                whiteouts.insert(path);
            }
            Some(Change::Opaque { dir }) => {
                opaques.insert(dir);
            }
            None => {}
        }
    }
    // overlayfs never looks for the opaque xattr on a layer's root, so this layer would silently show what it deletes.
    if opaques.contains("") {
        return Err(invalid("an opaque marker at the root has no overlayfs form: merge the layers instead".to_string()));
    }

    let moot = |path: &str| {
        successors(parent(path), |dir| parent(dir))
            .any(|dir| is_dir.get(dir) == Some(&false) || whiteouts.contains(dir) || opaques.contains(dir))
    };
    let opaque = opaques
        .iter()
        .filter(|p| match is_dir.get(*p) {
            Some(dir) => *dir,
            None => !whiteouts.contains(*p),
        })
        .chain(whiteouts.iter().filter(|p| is_dir.get(*p) == Some(&true)))
        .filter(|p| !moot(p))
        .cloned()
        .collect();
    let whiteouts = whiteouts.iter().filter(|p| !is_dir.contains_key(*p) && !moot(p)).cloned().collect();
    Ok(Overlay { whiteouts, opaque })
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

/// The entry's path and link target, from the GNU long name / PAX records when it has them (the header's own fields then hold a
/// truncated name).
fn extract_names<R: Read>(entry: &tar::Entry<'_, R>, options: &ConvertOptions) -> (String, String) {
    let text = |bytes: &[u8]| {
        let s = String::from_utf8_lossy(bytes).into_owned();
        if options.convert_backslash { s.replace('\\', "/") } else { s }
    };
    (text(&entry.path_bytes()), entry.link_name_bytes().map(|l| text(&l)).unwrap_or_default())
}

/// What one entry of a layer does.
enum Change {
    /// A node, or another name for one, at `path`. `link` is a hardlink's target (a clean path) or a symlink's (as written).
    Node { path: String, link: String },
    /// `.wh.<name>`: deletes the lower `path`.
    Whiteout { path: String },
    /// `.wh..wh..opq`: hides what lower layers have in `dir` (`""` is the root).
    Opaque { dir: String },
}

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// The one reading of a layer entry, used by every conversion. Paths come out in the writers' [`clean_path`] form, so `./a`, `/a` and
/// `a/` are one path. `None`: nothing for a filesystem (a PAX global header, ...).
fn read_entry<R: Read>(entry: &tar::Entry<'_, R>, options: &ConvertOptions) -> io::Result<Option<Change>> {
    let (name, link_name) = extract_names(entry, options);
    let path = clean_path(&name);
    let (dir, file) = path.rsplit_once('/').unwrap_or(("", &path));
    if file == OPAQUE_WHITEOUT {
        return Ok(Some(Change::Opaque { dir: dir.to_string() }));
    }
    if let Some(target) = file.strip_prefix(WHITEOUT_PREFIX) {
        if matches!(target, "" | "." | "..") {
            return Err(invalid(format!("whiteout {name} names no entry")));
        }
        let path = if dir.is_empty() { target.to_string() } else { format!("{dir}/{target}") };
        return Ok(Some(Change::Whiteout { path }));
    }

    use tar::EntryType as T;
    let entry_type = entry.header().entry_type();
    if !matches!(entry_type, T::Regular | T::GNUSparse | T::Link | T::Symlink | T::Char | T::Block | T::Directory | T::Fifo) {
        return Ok(None);
    }
    if path.is_empty() && entry_type != T::Directory {
        return Err(invalid(format!("{name} replaces the root directory")));
    }
    let link = if entry_type == T::Link { clean_path(&link_name) } else { link_name };
    Ok(Some(Change::Node { path, link }))
}

/// Write a single tar entry with PAX xattr support.
///
/// This variant takes a `tar::Entry` directly so it can extract PAX extensions.
fn write_tar_entry_with_pax<R: Read, S: FsSink>(
    fs: &mut S,
    entry: &mut tar::Entry<'_, R>,
    name: &str,
    link_name: &str,
) -> io::Result<()> {
    write_tar_entry_inner(fs, entry, name, link_name, &BTreeMap::new())
}

/// Write a tar entry, merging `extra_xattrs` on top of any PAX xattrs (used to
/// stamp `trusted.overlay.opaque` on opaque directories).
fn write_tar_entry_inner<R: Read, S: FsSink>(
    fs: &mut S,
    entry: &mut tar::Entry<'_, R>,
    name: &str,
    link_name: &str,
    extra_xattrs: &BTreeMap<String, Vec<u8>>,
) -> io::Result<()> {
    let header = entry.header().clone();
    let entry_type = header.entry_type();

    if entry_type == tar::EntryType::Link {
        fs.link(link_name, name)?;
        return Ok(());
    }

    let mode_bits = header
        .mode()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))? as u16;

    let typ: u16 = match entry_type {
        tar::EntryType::Regular | tar::EntryType::GNUSparse => format::S_IFREG,
        tar::EntryType::Symlink => format::S_IFLNK,
        tar::EntryType::Char => format::S_IFCHR,
        tar::EntryType::Block => format::S_IFBLK,
        tar::EntryType::Directory => format::S_IFDIR,
        tar::EntryType::Fifo => format::S_IFIFO,
        _ => return Ok(()),
    };

    let uid = header.uid().unwrap_or(0) as u32;
    let gid = header.gid().unwrap_or(0) as u32;
    // The entry's size, not the header's: a PAX `size` record or a sparse map overrides the header field.
    let size = entry.size() as i64;
    let mtime = header.mtime().unwrap_or(0);
    let devmajor = header.device_major().ok().flatten().unwrap_or(0);
    let devminor = header.device_minor().ok().flatten().unwrap_or(0);

    let mut xattrs = BTreeMap::new();
    if let Some(pax) = entry.pax_extensions()? {
        for ext in pax {
            let ext = ext.map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if let Some(attr_name) = ext
                .key()
                .ok()
                .and_then(|k| k.strip_prefix("SCHILY.xattr."))
            {
                xattrs.insert(attr_name.to_string(), ext.value_bytes().to_vec());
            }
        }
    }
    for (k, v) in extra_xattrs {
        xattrs.insert(k.clone(), v.clone());
    }

    let fs_mtime = mtime & 0x3ffffffff;

    let f = File {
        mode: (mode_bits & !format::TYPE_MASK) | typ,
        size,
        uid,
        gid,
        atime: fs_mtime,
        ctime: fs_mtime,
        mtime: fs_mtime,
        crtime: fs_mtime,
        linkname: link_name.to_string(),
        devmajor,
        devminor,
        xattrs,
    };

    fs.create(name, &f)?;

    if typ == format::S_IFREG && size > 0 {
        io::copy(entry, fs)?;
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Multi-layer merge internals
//
// One rule (OCI image spec): an entry of layer i at path p is written iff no
// higher layer has its own entry at p, and no layer above i deletes p or an
// ancestor of p, makes an ancestor of p opaque, or replaces one by a
// non-directory. A layer's entry implies its ancestors are directories there, so
// a lower symlink or file at one of them is replaced (as overlayfs shows it: the
// symlink is never followed). Paths are compared in one form, `clean_path`.
// ---------------------------------------------------------------------------

/// What layers do to lower ones at one path: the highest layer index that does each (0 = none, as layer 0 has nothing below).
#[derive(Default, Clone, Copy)]
struct Above {
    /// Has its own entry at the path (or implies a directory over a non-directory), or deletes it: lower entries at the path are hidden.
    at: usize,
    /// Deletes the path, makes it opaque, or has a non-directory there: lower entries under the path are hidden.
    under: usize,
}

#[derive(Default)]
struct Hidden(HashMap<String, Above>);

impl Hidden {
    fn mark(&mut self, path: String, at: usize, under: usize) {
        let above = self.0.entry(path).or_default();
        above.at = above.at.max(at);
        above.under = above.under.max(under);
    }

    /// The merge rule: is the entry of `layer` at `path` part of the image?
    fn visible(&self, layer: usize, path: &str) -> bool {
        self.0.get(path).is_none_or(|a| a.at <= layer)
            && successors(parent(path), |dir| parent(dir))
                .all(|dir| self.0.get(dir).is_none_or(|a| a.under <= layer))
    }
}

/// The parent of a clean path; the root is `""` and has none.
fn parent(path: &str) -> Option<&str> {
    (!path.is_empty()).then(|| path.rsplit_once('/').map_or("", |(dir, _)| dir))
}

/// An entry's place in the input: (layer, position in that layer's tar).
type EntryId = (usize, usize);

#[derive(Default)]
struct LayerMerge {
    hidden: Hidden,
    /// Content whose own name is hidden while a hardlink to it is not: written at that link's path instead.
    moved: HashMap<EntryId, String>,
    /// Each visible hardlink: the path it links to, or `None` when its own path is where the content moved.
    links: HashMap<EntryId, Option<String>>,
}

/// Scan all layers, bottom-to-top, for what each hides and what each hardlink names.
fn scan_layers<R: Read + Seek>(layers: &mut [R], options: &ConvertOptions) -> io::Result<LayerMerge> {
    let mut merge = LayerMerge::default();
    // path → (layer that last put a non-directory there, the entry holding its content and that entry's path)
    let mut files: HashMap<String, (usize, EntryId, String)> = HashMap::new();
    let mut links: Vec<(EntryId, String, EntryId, String)> = Vec::new();

    for (layer_idx, layer) in layers.iter_mut().enumerate() {
        layer.seek(SeekFrom::Start(0))?;
        let mut archive = tar::Archive::new(layer);
        // The layer's markers, applied after its entries: they hide lower layers only, so a hardlink of this layer finds a lower
        // target wherever the tar puts them.
        let mut markers: Vec<(String, usize, usize)> = Vec::new();
        for (position, entry_result) in archive.entries()?.enumerate() {
            let entry = entry_result?;
            let id = (layer_idx, position);
            let (path, target) = match read_entry(&entry, options).map_err(|e| invalid(format!("layer {layer_idx}: {e}")))? {
                Some(Change::Node { path, link }) => (path, link),
                Some(Change::Whiteout { path }) => {
                    markers.push((path, layer_idx, layer_idx));
                    continue;
                }
                Some(Change::Opaque { dir }) => {
                    markers.push((dir, 0, layer_idx));
                    continue;
                }
                None => continue,
            };
            let entry_type = entry.header().entry_type();
            let is_dir = entry_type == tar::EntryType::Directory;
            // The entry's ancestors are directories at this layer: a lower symlink or file at one of them is replaced.
            for dir in successors(parent(&path), |dir| parent(dir)) {
                if files.get(dir).is_some_and(|(put, ..)| *put < layer_idx && merge.hidden.visible(*put, dir)) {
                    files.remove(dir);
                    merge.hidden.mark(dir.to_string(), layer_idx, 0);
                }
            }
            if entry_type == tar::EntryType::Link {
                // The target as it stands at this layer: `hidden` holds only the layers up to here.
                let Some((_, content, at)) =
                    files.get(&target).filter(|(put, ..)| merge.hidden.visible(*put, &target)).cloned()
                else {
                    return Err(invalid(format!("layer {layer_idx}: hardlink {path} -> {target}: no such file")));
                };
                links.push((id, path.clone(), content, at.clone()));
                files.insert(path.clone(), (layer_idx, content, at));
            } else if is_dir {
                files.remove(&path);
            } else {
                files.insert(path.clone(), (layer_idx, id, path.clone()));
            }
            merge.hidden.mark(path, layer_idx, if is_dir { 0 } else { layer_idx });
        }
        for (path, at, under) in markers {
            merge.hidden.mark(path, at, under);
        }
    }

    // Now that every layer is known: what does each surviving hardlink link to?
    for (id, path, content, at) in links {
        if !merge.hidden.visible(id.0, &path) {
            continue;
        }
        let to = if let Some(moved) = merge.moved.get(&content) {
            Some(moved.clone())
        } else if merge.hidden.visible(content.0, &at) && files.get(&at).is_some_and(|f| f.1 == content) {
            Some(at)
        } else {
            merge.moved.insert(content, path);
            None
        };
        merge.links.insert(id, to);
    }
    Ok(merge)
}

/// Write one layer's share of the merged image.
fn write_layer_entries<R: Read, S: FsSink>(
    fs: &mut S,
    layer: R,
    layer_idx: usize,
    merge: &LayerMerge,
    options: &ConvertOptions,
) -> io::Result<()> {
    let mut archive = tar::Archive::new(layer);
    for (position, entry_result) in archive.entries()?.enumerate() {
        let mut entry = entry_result?;
        // Markers are not files: `scan_layers` has applied them.
        let Some(Change::Node { mut path, mut link }) = read_entry(&entry, options)? else {
            continue;
        };
        let entry_type = entry.header().entry_type();
        let id = (layer_idx, position);
        // The layer's directories exist even when this entry does not (a higher layer deleted it): the tar may carry no entry for them.
        // Make the deepest of them that survives.
        let below_a_kept_dir = successors(Some(path.as_str()), |p| parent(p))
            .find(|p| parent(p).is_some_and(|dir| merge.hidden.visible(layer_idx, dir)));
        if let Some(below) = below_a_kept_dir {
            fs.make_parents(below)?;
        }
        if let Some(moved) = merge.moved.get(&id) {
            path.clone_from(moved);
        } else if !merge.hidden.visible(layer_idx, &path) {
            continue;
        } else if entry_type == tar::EntryType::Link {
            let Some(Some(target)) = merge.links.get(&id) else {
                continue;
            };
            link.clone_from(target);
        }

        fs.make_parents(&path)?;
        write_tar_entry_with_pax(fs, &mut entry, &path, &link)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::io::Cursor;

    /// Build a tar archive in memory from a list of (path, content) pairs.
    fn build_tar(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for &(path, data) in entries {
            let mut header = tar::Header::new_gnu();
            header.set_path(path).unwrap();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_entry_type(tar::EntryType::Regular);
            header.set_cksum();
            builder.append(&header, data).unwrap();
        }
        builder.into_inner().unwrap()
    }

    /// Build a tar archive with directory entries too.
    fn build_tar_with_dirs(entries: &[TarEntry<'_>]) -> Vec<u8> {
        let mut builder = tar::Builder::new(Vec::new());
        for entry in entries {
            match entry {
                TarEntry::File(path, data) => {
                    let mut header = tar::Header::new_gnu();
                    header.set_path(path).unwrap();
                    header.set_size(data.len() as u64);
                    header.set_mode(0o644);
                    header.set_entry_type(tar::EntryType::Regular);
                    header.set_cksum();
                    builder.append(&header, *data).unwrap();
                }
                TarEntry::Dir(path) => {
                    let mut header = tar::Header::new_gnu();
                    header.set_path(*path).unwrap();
                    header.set_size(0);
                    header.set_mode(0o755);
                    header.set_entry_type(tar::EntryType::Directory);
                    header.set_cksum();
                    builder.append(&header, &[][..]).unwrap();
                }
                TarEntry::Whiteout(path) => {
                    let mut header = tar::Header::new_gnu();
                    header.set_path(*path).unwrap();
                    header.set_size(0);
                    header.set_mode(0o644);
                    header.set_entry_type(tar::EntryType::Regular);
                    header.set_cksum();
                    builder.append(&header, &[][..]).unwrap();
                }
            }
        }
        builder.into_inner().unwrap()
    }

    enum TarEntry<'a> {
        File(&'a str, &'a [u8]),
        Dir(&'a str),
        Whiteout(&'a str),
    }

    /// Read a file from ext4 image bytes using the reader.
    fn read_file(image: &[u8], path: &str) -> Option<Vec<u8>> {
        let mut reader = crate::reader::Reader::new(Cursor::new(image)).ok()?;
        let entries = reader.walk().ok()?;
        let normalized = path.trim_start_matches('/');
        let entry = entries.iter().find(|e| e.path == normalized)?;
        let inode = reader.read_inode(entry.inode_number).ok()?;
        let data = reader.read_data(&inode).ok()?;
        Some(data)
    }

    /// Check if a path exists in the ext4 image.
    fn path_exists(image: &[u8], path: &str) -> bool {
        let mut reader = match crate::reader::Reader::new(Cursor::new(image)) {
            Ok(r) => r,
            Err(_) => return false,
        };
        let entries = match reader.walk() {
            Ok(e) => e,
            Err(_) => return false,
        };
        let normalized = path.trim_start_matches('/');
        entries.iter().any(|e| e.path == normalized)
    }

    #[test]
    fn test_merge_two_layers() {
        let layer0 = build_tar(&[("a.txt", b"hello")]);
        let layer1 = build_tar(&[("b.txt", b"world")]);

        let mut layers: Vec<Cursor<Vec<u8>>> = vec![
            Cursor::new(layer0),
            Cursor::new(layer1),
        ];
        let output = Cursor::new(Vec::new());
        let opts = ConvertOptions::default();
        let result = convert_oci_layers_to_ext4(&mut layers, output, &opts).unwrap();
        let image = result.into_inner();

        assert_eq!(read_file(&image, "/a.txt").unwrap(), b"hello");
        assert_eq!(read_file(&image, "/b.txt").unwrap(), b"world");
    }

    #[test]
    fn test_merge_override() {
        let layer0 = build_tar(&[("a.txt", b"old")]);
        let layer1 = build_tar(&[("a.txt", b"new")]);

        let mut layers: Vec<Cursor<Vec<u8>>> = vec![
            Cursor::new(layer0),
            Cursor::new(layer1),
        ];
        let output = Cursor::new(Vec::new());
        let opts = ConvertOptions::default();
        let result = convert_oci_layers_to_ext4(&mut layers, output, &opts).unwrap();
        let image = result.into_inner();

        assert_eq!(read_file(&image, "/a.txt").unwrap(), b"new");
    }

    #[test]
    fn test_merge_whiteout() {
        let layer0 = build_tar(&[("a.txt", b"hello"), ("b.txt", b"keep")]);
        let layer1 = build_tar_with_dirs(&[
            TarEntry::Whiteout(".wh.a.txt"),
        ]);

        let mut layers: Vec<Cursor<Vec<u8>>> = vec![
            Cursor::new(layer0),
            Cursor::new(layer1),
        ];
        let output = Cursor::new(Vec::new());
        let opts = ConvertOptions::default();
        let result = convert_oci_layers_to_ext4(&mut layers, output, &opts).unwrap();
        let image = result.into_inner();

        assert!(!path_exists(&image, "/a.txt"));
        assert_eq!(read_file(&image, "/b.txt").unwrap(), b"keep");
    }

    #[test]
    fn test_merge_opaque_whiteout() {
        let layer0 = build_tar_with_dirs(&[
            TarEntry::Dir("dir/"),
            TarEntry::File("dir/a.txt", b"from-base"),
            TarEntry::File("dir/b.txt", b"from-base"),
        ]);
        let layer1 = build_tar_with_dirs(&[
            TarEntry::Dir("dir/"),
            TarEntry::Whiteout("dir/.wh..wh..opq"),
            TarEntry::File("dir/c.txt", b"from-top"),
        ]);

        let mut layers: Vec<Cursor<Vec<u8>>> = vec![
            Cursor::new(layer0),
            Cursor::new(layer1),
        ];
        let output = Cursor::new(Vec::new());
        let opts = ConvertOptions::default();
        let result = convert_oci_layers_to_ext4(&mut layers, output, &opts).unwrap();
        let image = result.into_inner();

        assert!(!path_exists(&image, "/dir/a.txt"));
        assert!(!path_exists(&image, "/dir/b.txt"));
        assert_eq!(read_file(&image, "/dir/c.txt").unwrap(), b"from-top");
        assert!(path_exists(&image, "/dir"));
    }

    #[test]
    fn test_merge_three_layers() {
        let layer0 = build_tar(&[
            ("a.txt", b"base-a"),
            ("b.txt", b"base-b"),
            ("c.txt", b"base-c"),
        ]);
        let layer1 = build_tar_with_dirs(&[
            TarEntry::File("b.txt", b"mid-b"),
            TarEntry::File("d.txt", b"mid-d"),
        ]);
        let layer2 = build_tar_with_dirs(&[
            TarEntry::Whiteout(".wh.c.txt"),
            TarEntry::File("d.txt", b"top-d"),
        ]);

        let mut layers: Vec<Cursor<Vec<u8>>> = vec![
            Cursor::new(layer0),
            Cursor::new(layer1),
            Cursor::new(layer2),
        ];
        let output = Cursor::new(Vec::new());
        let opts = ConvertOptions::default();
        let result = convert_oci_layers_to_ext4(&mut layers, output, &opts).unwrap();
        let image = result.into_inner();

        assert_eq!(read_file(&image, "/a.txt").unwrap(), b"base-a");
        assert_eq!(read_file(&image, "/b.txt").unwrap(), b"mid-b");
        assert!(!path_exists(&image, "/c.txt"));
        assert_eq!(read_file(&image, "/d.txt").unwrap(), b"top-d");
    }

    #[test]
    fn test_single_layer_merge() {
        let layer0 = build_tar(&[("hello.txt", b"hello world")]);

        let mut layers: Vec<Cursor<Vec<u8>>> = vec![Cursor::new(layer0)];
        let output = Cursor::new(Vec::new());
        let opts = ConvertOptions::default();
        let result = convert_oci_layers_to_ext4(&mut layers, output, &opts).unwrap();
        let image = result.into_inner();

        assert_eq!(read_file(&image, "/hello.txt").unwrap(), b"hello world");
    }

    #[test]
    fn test_empty_layers() {
        let mut layers: Vec<Cursor<Vec<u8>>> = vec![];
        let output = Cursor::new(Vec::new());
        let opts = ConvertOptions::default();
        let result = convert_oci_layers_to_ext4(&mut layers, output, &opts);
        assert!(result.is_ok());
    }

    /// Build a representative multi-layer OCI image: base files, an override,
    /// a nested directory, a whiteout, and an opaque whiteout. Returns fresh
    /// tar bytes each call so repeated conversions never share mutable state.
    fn representative_layers() -> Vec<Vec<u8>> {
        let layer0 = build_tar_with_dirs(&[
            TarEntry::Dir("etc/"),
            TarEntry::File("etc/hostname", b"base-host"),
            TarEntry::File("etc/passwd", b"root:x:0:0"),
            TarEntry::Dir("var/"),
            TarEntry::Dir("var/log/"),
            TarEntry::File("var/log/old.log", b"stale"),
            TarEntry::File("readme.txt", b"base readme"),
        ]);
        let layer1 = build_tar_with_dirs(&[
            // Override a base file.
            TarEntry::File("etc/hostname", b"top-host"),
            // Delete a base file.
            TarEntry::Whiteout("etc/.wh.passwd"),
            // Opaque-whiteout the log dir, then add a new entry.
            TarEntry::Dir("var/log/"),
            TarEntry::Whiteout("var/log/.wh..wh..opq"),
            TarEntry::File("var/log/new.log", b"fresh"),
            // Add a brand new nested tree.
            TarEntry::Dir("app/"),
            TarEntry::File("app/main.bin", b"\x00\x01\x02\x03binary-ish\xff"),
        ]);
        vec![layer0, layer1]
    }

    /// Convert the representative layers with a fixed UUID and return the
    /// resulting ext4 image bytes.
    fn convert_with_fixed_uuid() -> Vec<u8> {
        let raw = representative_layers();
        let mut layers: Vec<Cursor<Vec<u8>>> = raw.into_iter().map(Cursor::new).collect();
        let opts = ConvertOptions {
            convert_backslash: false,
            writer_options: vec![
                WriterOption::MaximumDiskSize(64 * 1024 * 1024),
                // Pinning the UUID is what makes the output reproducible: it
                // seeds the superblock UUID and the directory hash seed.
                WriterOption::Uuid([0x42u8; 16]),
                WriterOption::Journal(1024),
            ],
        };
        let output = Cursor::new(Vec::new());
        convert_oci_layers_to_ext4(&mut layers, output, &opts)
            .unwrap()
            .into_inner()
    }

    /// The whole OCI→ext4 conversion must be byte-for-byte deterministic when
    /// the writer options (including UUID) are fixed. This is the invariant the
    /// `bless` pipeline relies on for content-addressed, reproducible images.
    #[test]
    fn test_conversion_is_byte_deterministic() {
        let a = convert_with_fixed_uuid();
        let b = convert_with_fixed_uuid();
        let c = convert_with_fixed_uuid();

        assert_eq!(a.len(), b.len(), "image length must be stable");
        assert_eq!(a, b, "two conversions of the same input must be byte-identical");
        assert_eq!(b, c, "conversion must be byte-identical across repeated runs");

        // Sanity: the image actually contains the merged result, not an empty fs.
        assert_eq!(read_file(&a, "/etc/hostname").unwrap(), b"top-host");
        assert!(!path_exists(&a, "/etc/passwd"), "whiteout must delete passwd");
        assert!(!path_exists(&a, "/var/log/old.log"), "opaque whiteout must drop old.log");
        assert_eq!(read_file(&a, "/var/log/new.log").unwrap(), b"fresh");
        assert_eq!(read_file(&a, "/app/main.bin").unwrap(), b"\x00\x01\x02\x03binary-ish\xff");
    }

    /// Overlay-preserving single-layer conversion must keep deletion markers in
    /// the on-disk form overlayfs understands: char-device `0,0` for `.wh.<f>`
    /// and `trusted.overlay.opaque=y` for `.wh..wh..opq`.
    #[test]
    fn test_layer_overlay_whiteout_and_opaque() {
        let layer = build_tar_with_dirs(&[
            TarEntry::Dir("etc/"),
            TarEntry::File("etc/keep", b"k"),
            TarEntry::Whiteout("etc/.wh.removed"),
            TarEntry::Dir("opq/"),
            TarEntry::Whiteout("opq/.wh..wh..opq"),
            TarEntry::File("opq/new", b"n"),
        ]);
        let opts = ConvertOptions {
            convert_backslash: false,
            writer_options: vec![WriterOption::Uuid([0x42u8; 16]), WriterOption::Journal(1024)],
        };
        let image = convert_layer_to_ext4(Cursor::new(layer), Cursor::new(Vec::new()), &opts)
            .unwrap()
            .into_inner();

        let mut reader = crate::reader::Reader::new(Cursor::new(&image)).unwrap();
        let entries = reader.walk().unwrap();
        let by = |p: &str| entries.iter().find(|e| e.path == p);

        assert!(by("etc/keep").is_some(), "normal file preserved");
        let wh = by("etc/removed").expect("whiteout present as a node");
        assert_eq!(wh.mode & format::TYPE_MASK, format::S_IFCHR, "whiteout is a char device");
        assert_eq!((wh.devmajor, wh.devminor), (0, 0), "whiteout rdev is 0,0");
        let opq = by("opq").expect("opaque dir present");
        assert_eq!(
            opq.xattrs.get(OVERLAY_OPAQUE_XATTR).map(Vec::as_slice),
            Some(b"y".as_slice()),
            "opaque dir carries trusted.overlay.opaque=y",
        );
        // The whiteout marker itself must not survive as a regular file.
        assert!(by("etc/.wh.removed").is_none());
        assert!(by("opq/.wh..wh..opq").is_none());
    }

    /// Single-layer overlay conversion is byte-deterministic for a fixed UUID —
    /// the property that lets a shared layer dedup across images.
    #[test]
    fn test_layer_overlay_is_byte_deterministic() {
        let opts = ConvertOptions {
            convert_backslash: false,
            writer_options: vec![
                WriterOption::MaximumDiskSize(64 * 1024 * 1024),
                WriterOption::Uuid([0x7u8; 16]),
                WriterOption::Journal(1024),
            ],
        };
        let make = || {
            let layer = build_tar_with_dirs(&[
                TarEntry::Dir("a/"),
                TarEntry::File("a/f", b"contents"),
                TarEntry::Whiteout("a/.wh.gone"),
            ]);
            convert_layer_to_ext4(Cursor::new(layer), Cursor::new(Vec::new()), &opts)
                .unwrap()
                .into_inner()
        };
        assert_eq!(make(), make(), "same layer + same UUID must be byte-identical");
    }

    /// A different UUID must change the bytes (proving the UUID genuinely flows
    /// into the image) while everything else stays fixed — so reproducibility
    /// depends solely on pinning the UUID, which `bless` now derives
    /// deterministically from the manifest digest.
    #[test]
    fn test_uuid_controls_output_bytes() {
        let with_a = {
            let raw = representative_layers();
            let mut layers: Vec<Cursor<Vec<u8>>> = raw.into_iter().map(Cursor::new).collect();
            let opts = ConvertOptions {
                convert_backslash: false,
                writer_options: vec![WriterOption::Uuid([0x11u8; 16])],
            };
            convert_oci_layers_to_ext4(&mut layers, Cursor::new(Vec::new()), &opts)
                .unwrap()
                .into_inner()
        };
        let with_b = {
            let raw = representative_layers();
            let mut layers: Vec<Cursor<Vec<u8>>> = raw.into_iter().map(Cursor::new).collect();
            let opts = ConvertOptions {
                convert_backslash: false,
                writer_options: vec![WriterOption::Uuid([0x22u8; 16])],
            };
            convert_oci_layers_to_ext4(&mut layers, Cursor::new(Vec::new()), &opts)
                .unwrap()
                .into_inner()
        };

        assert_eq!(with_a.len(), with_b.len(), "only the UUID changed; layout is identical");
        assert_ne!(with_a, with_b, "the UUID must actually flow into the image bytes");
    }

    // ---- The merge rule: a marker or a replacement in layer L hides what is BELOW L only ----

    use tar::EntryType as T;

    /// One entry: `(type, path, file content or link target)`. Names of any length go out as GNU long name / long link records.
    fn layer(entries: &[(T, &str, &str)]) -> Vec<u8> {
        let mut b = tar::Builder::new(Vec::new());
        for &(kind, path, arg) in entries {
            let data: &[u8] = if kind == T::Regular { arg.as_bytes() } else { b"" };
            let mut h = tar::Header::new_gnu();
            h.set_entry_type(kind);
            h.set_size(data.len() as u64);
            h.set_mode(if kind == T::Directory { 0o755 } else { 0o644 });
            // Raw name bytes: `set_path` would rewrite the `./` and `/` spellings under test.
            let links = matches!(kind, T::Link | T::Symlink);
            if path.len() <= 100 && (!links || arg.len() <= 100) {
                h.as_old_mut().name[..path.len()].copy_from_slice(path.as_bytes());
                if links {
                    h.set_link_name_literal(arg).unwrap();
                }
                h.set_cksum();
                b.append(&h, data).unwrap();
            } else if links {
                b.append_link(&mut h, path, arg).unwrap();
            } else {
                b.append_data(&mut h, path, data).unwrap();
            }
        }
        b.into_inner().unwrap()
    }

    const F: T = T::Regular;
    const D: T = T::Directory;

    fn wh(path: &str) -> (T, &str, &str) {
        (T::Regular, path, "")
    }

    /// The image's tree: path → `d`, `f:{content}` or `l:{target}`.
    fn tree(image: &[u8]) -> BTreeMap<String, String> {
        let mut r = crate::reader::Reader::new(Cursor::new(image)).unwrap();
        let mut out = BTreeMap::new();
        for e in r.walk().unwrap() {
            if e.path == "lost+found" {
                continue;
            }
            let v = match e.mode & format::TYPE_MASK {
                format::S_IFDIR => "d".to_string(),
                format::S_IFLNK => format!("l:{}", e.symlink_target.unwrap()),
                _ => {
                    let inode = r.read_inode(e.inode_number).unwrap();
                    format!("f:{}", String::from_utf8(r.read_data(&inode).unwrap()).unwrap())
                }
            };
            out.insert(e.path, v);
        }
        out
    }

    fn try_merge(layers: Vec<Vec<u8>>) -> io::Result<BTreeMap<String, String>> {
        let mut layers: Vec<_> = layers.into_iter().map(Cursor::new).collect();
        let out = convert_oci_layers_to_ext4(&mut layers, Cursor::new(Vec::new()), &ConvertOptions::default())?;
        Ok(tree(&out.into_inner()))
    }

    fn merge(layers: &[&[(T, &str, &str)]]) -> BTreeMap<String, String> {
        try_merge(layers.iter().map(|l| layer(l)).collect()).unwrap()
    }

    fn want(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries.iter().map(|&(p, v)| (p.to_string(), v.to_string())).collect()
    }

    /// GLIDE-002: `RUN rm -rf /secrets` must remove what is under the directory.
    #[test]
    fn glide_002_a_deleted_directory_stays_deleted() {
        let got = merge(&[
            &[(D, "secrets/", ""), (F, "secrets/key", "k"), (D, "secrets/deep/", ""), (F, "secrets/deep/key", "k2")],
            &[wh(".wh.secrets")],
        ]);
        assert_eq!(got, want(&[]));
    }

    /// GLIDE-003: a path deleted in one layer and created again in a higher one is there.
    #[test]
    fn glide_003_a_recreated_file_is_there() {
        let got = merge(&[&[(F, "a", "0")], &[wh(".wh.a")], &[(F, "a", "2")]]);
        assert_eq!(got, want(&[("a", "f:2")]));
    }

    #[test]
    fn a_recreated_directory_has_only_the_new_children() {
        let got = merge(&[
            &[(D, "d/", ""), (F, "d/old", "0")],
            &[wh(".wh.d")],
            &[(D, "d/", ""), (F, "d/new", "2")],
        ]);
        assert_eq!(got, want(&[("d", "d"), ("d/new", "f:2")]));
    }

    #[test]
    fn a_directory_replaced_by_a_file_or_symlink_loses_its_children() {
        let lower: &[(T, &str, &str)] = &[(D, "d/", ""), (F, "d/x", "0"), (D, "d/e/", ""), (F, "d/e/y", "0")];
        assert_eq!(merge(&[lower, &[(F, "d", "1")]]), want(&[("d", "f:1")]));
        assert_eq!(merge(&[lower, &[(T::Symlink, "d", "t")]]), want(&[("d", "l:t")]));
        // And a directory over that again does not bring them back.
        assert_eq!(merge(&[lower, &[(F, "d", "1")], &[(D, "d/", "")]]), want(&[("d", "d")]));
        // The reverse: a file replaced by a directory.
        assert_eq!(merge(&[&[(F, "d", "0")], &[(D, "d/", ""), (F, "d/x", "1")]]), want(&[("d", "d"), ("d/x", "f:1")]));
    }

    #[test]
    fn markers_hide_lower_layers_only_in_any_order() {
        let lower: &[(T, &str, &str)] = &[(D, "d/", ""), (F, "d/old", "0"), (F, "d/a", "0")];
        let expect = want(&[("d", "d"), ("d/a", "f:1")]);
        let old = want(&[("d", "d"), ("d/a", "f:1"), ("d/old", "f:0")]);
        assert_eq!(merge(&[lower, &[wh("d/.wh.a"), (F, "d/a", "1")]]), old);
        assert_eq!(merge(&[lower, &[(F, "d/a", "1"), wh("d/.wh.a")]]), old);
        assert_eq!(merge(&[lower, &[(D, "d/", ""), (F, "d/a", "1"), wh("d/.wh..wh..opq")]]), expect);
        assert_eq!(merge(&[lower, &[(D, "d/", ""), wh("d/.wh..wh..opq"), (F, "d/a", "1")]]), expect);
    }

    #[test]
    fn a_name_that_only_starts_with_the_deleted_name_stays() {
        let got = merge(&[
            &[(F, "secrets2", "a"), (D, "secrets/", ""), (F, "secrets/k", "k"), (F, "secrets.bak", "b")],
            &[wh(".wh.secrets")],
        ]);
        assert_eq!(got, want(&[("secrets.bak", "f:b"), ("secrets2", "f:a")]));
    }

    #[test]
    fn path_spellings_name_one_path() {
        let lower: &[(T, &str, &str)] = &[(D, "./d/", ""), (F, "./d/x", "0"), (F, "/e", "0"), (F, "g", "0")];
        assert_eq!(merge(&[lower, &[wh("/.wh.d"), wh("./.wh.e"), wh(".wh.g")]]), want(&[]));
        assert_eq!(merge(&[lower, &[(F, "d", "1"), (F, "./e", "1"), (F, "/g", "1")]]), want(&[("d", "f:1"), ("e", "f:1"), ("g", "f:1")]));
    }

    #[test]
    fn an_opaque_marker_at_the_root_hides_every_lower_entry() {
        let lower: &[(T, &str, &str)] = &[(D, "d/", ""), (F, "d/x", "0"), (F, "a", "0")];
        for marker in [".wh..wh..opq", "./.wh..wh..opq", "/.wh..wh..opq"] {
            assert_eq!(merge(&[lower, &[wh(marker), (F, "b", "1")]]), want(&[("b", "f:1")]), "{marker}");
        }
    }

    #[test]
    fn a_whiteout_that_names_no_entry_fails_the_conversion() {
        for marker in ["d/.wh.", "d/.wh..", "d/.wh..."] {
            let r = try_merge(vec![layer(&[(D, "d/", "")]), layer(&[wh(marker)])]);
            assert_eq!(r.unwrap_err().kind(), io::ErrorKind::InvalidData, "{marker}");
        }
    }

    /// A hardlink keeps the content it was made to, whatever a higher layer does to the target's name.
    #[test]
    fn a_hardlink_keeps_its_content_when_the_target_name_goes() {
        let lower: &[(T, &str, &str)] =
            &[(D, "d/", ""), (F, "d/t", "old"), (T::Link, "l", "d/t"), (T::Link, "m", "d/t"), (T::Link, "n", "l")];
        let kept = [("l", "f:old"), ("m", "f:old"), ("n", "f:old")];
        for (upper, extra) in [
            (vec![wh("d/.wh.t")], vec![("d", "d")]),
            (vec![wh(".wh.d")], vec![]),
            (vec![(F, "d/t", "new")], vec![("d", "d"), ("d/t", "f:new")]),
            (vec![(F, "d", "file")], vec![("d", "f:file")]),
        ] {
            let got = merge(&[lower, &upper]);
            assert_eq!(got, want(&[&kept[..], &extra[..]].concat()), "{upper:?}");
        }
        // The names stay one file.
        let mut layers = vec![Cursor::new(layer(lower)), Cursor::new(layer(&[wh(".wh.d")]))];
        let image = convert_oci_layers_to_ext4(&mut layers, Cursor::new(Vec::new()), &ConvertOptions::default()).unwrap().into_inner();
        let mut r = crate::reader::Reader::new(Cursor::new(&image)).unwrap();
        let inodes: HashSet<u32> =
            r.walk().unwrap().iter().filter(|e| ["l", "m", "n"].contains(&e.path.as_str())).map(|e| e.inode_number).collect();
        assert_eq!(inodes.len(), 1);
    }

    #[test]
    fn a_hardlink_to_a_name_that_is_gone_fails_the_conversion() {
        let link: &[(T, &str, &str)] = &[(T::Link, "l", "t")];
        for layers in [vec![layer(&[(F, "t", "0")]), layer(&[wh(".wh.t")]), layer(link)], vec![layer(link)]] {
            assert!(try_merge(layers).is_err());
        }
    }

    /// containerd's overlayfs snapshotter and Docker's overlay2 unpack a layer into its own upper directory: a `d/f` with no `d/` entry
    /// makes a real directory `d` there, which hides a lower symlink or file of that name. Nothing is followed, so nothing lands elsewhere.
    #[test]
    fn a_child_of_a_lower_non_directory_makes_it_a_directory() {
        for target in ["e", "/e", "../../e", "/../e", "missing"] {
            let got = merge(&[&[(D, "e/", ""), (F, "e/x", "0"), (T::Symlink, "d", target)], &[(F, "d/f", "1")]]);
            assert_eq!(got, want(&[("d", "d"), ("d/f", "f:1"), ("e", "d"), ("e/x", "f:0")]), "{target}");
        }
        let got = merge(&[&[(F, "d", "0")], &[(F, "d/g/f", "1")]]);
        assert_eq!(got, want(&[("d", "d"), ("d/g", "d"), ("d/g/f", "f:1")]));
        // A hardlink under it, and a hardlink that keeps the replaced file's content.
        let got = merge(&[&[(F, "d", "0"), (T::Link, "k", "d"), (F, "t", "t")], &[(T::Link, "d/l", "t")]]);
        assert_eq!(got, want(&[("d", "d"), ("d/l", "f:t"), ("k", "f:0"), ("t", "f:t")]));
    }

    /// The directory a layer made stays when a higher layer deletes what was in it.
    #[test]
    fn a_directory_a_layer_implies_stays_when_its_child_is_deleted() {
        for lower in [&[(T::Symlink, "d", "e")][..], &[(F, "d", "0")], &[]] {
            let got = merge(&[lower, &[(F, "d/f", "1")], &[(D, "d/", ""), wh("d/.wh.f")]]);
            assert_eq!(got, want(&[("d", "d")]), "{lower:?}");
            let got = merge(&[lower, &[(F, "d/g/f", "1")], &[wh("d/g/.wh.f")]]);
            assert_eq!(got, want(&[("d", "d"), ("d/g", "d")]), "{lower:?}");
            // The deleted thing is the directory the child was in: the one above it stays.
            let got = merge(&[lower, &[(F, "d/g/f", "1")], &[(D, "d/", ""), wh("d/.wh.g")]]);
            assert_eq!(got, want(&[("d", "d")]), "{lower:?}");
        }
    }

    /// A layer's markers hide lower layers only, so its own hardlink finds a lower target on either side of them.
    #[test]
    fn a_hardlink_to_a_lower_file_its_layer_deletes_works_in_any_order() {
        let lower: &[(T, &str, &str)] = &[(D, "d/", ""), (F, "d/a", "0")];
        let link = (T::Link, "b", "d/a");
        for (marker, extra) in [("d/.wh.a", vec![("d", "d")]), (".wh.d", vec![]), ("d/.wh..wh..opq", vec![("d", "d")]), (".wh..wh..opq", vec![])] {
            let expect = want(&[&[("b", "f:0")][..], &extra[..]].concat());
            assert_eq!(merge(&[lower, &[wh(marker), link]]), expect, "{marker} first");
            assert_eq!(merge(&[lower, &[link, wh(marker)]]), expect, "{marker} last");
        }
    }

    /// Names over 100 bytes are GNU long name / long link records, not the header's name field.
    #[test]
    fn long_names_are_read_from_their_records() {
        let dir = "n".repeat(120);
        let (file, link, sym) = (format!("{dir}/file"), format!("{dir}/link"), format!("{dir}/sym"));
        let lower: &[(T, &str, &str)] =
            &[(D, &dir, ""), (F, &file, "x"), (T::Link, &link, &file), (T::Symlink, &sym, &file)];
        let got = merge(&[lower]);
        assert_eq!(got, want(&[(&dir, "d"), (&file, "f:x"), (&link, "f:x"), (&sym, &format!("l:{file}"))]));
        assert_eq!(merge(&[lower, &[wh(&format!(".wh.{dir}"))]]), want(&[]));
        assert_eq!(merge(&[lower, &[wh(&format!("{dir}/.wh.file")), wh(&format!("{dir}/.wh.link"))]]).len(), 2);

        let single = convert_layer_to_ext4(Cursor::new(layer(lower)), Cursor::new(Vec::new()), &ConvertOptions::default());
        assert_eq!(tree(&single.unwrap().into_inner()), got);
    }

    #[test]
    fn long_names_are_read_from_pax_records() {
        let name = "p".repeat(150);
        let mut b = tar::Builder::new(Vec::new());
        let body = format!("path={name}\n");
        let record = format!("{} {body}", body.len() + 4);
        let mut h = tar::Header::new_ustar();
        h.set_entry_type(T::XHeader);
        h.set_size(record.len() as u64);
        b.append_data(&mut h, "pax", record.as_bytes()).unwrap();
        let mut h = tar::Header::new_ustar();
        h.set_entry_type(F);
        h.set_size(1);
        h.set_mode(0o644);
        b.append_data(&mut h, "truncated", &b"x"[..]).unwrap();
        assert_eq!(try_merge(vec![b.into_inner().unwrap()]).unwrap(), want(&[(&name, "f:x")]));
    }

    /// Diffing two images and merging the delta on the base gives the target.
    #[test]
    fn a_diff_merged_on_its_base_gives_the_target() {
        let long = "s".repeat(130);
        let base: &[(T, &str, &str)] = &[
            (D, "gone/", ""), (F, "gone/x", "0"), (D, "gone/y/", ""), (F, "gone/y/z", "0"),
            (D, "tofile/", ""), (F, "tofile/x", "0"),
            (D, "tolink/", ""), (F, "tolink/x", "0"),
            (F, "todir", "0"), (F, "keep", "0"), (F, "gone2", "0"),
            (F, "h1", "shared"), (T::Link, "h2", "h1"),
        ];
        let target: &[(T, &str, &str)] = &[
            (F, "tofile", "file now"), (T::Symlink, "tolink", "keep"), (D, "todir/", ""), (F, "todir/x", "1"),
            (F, "keep", "0"), (F, "h1", "changed!"), (F, "h2", "shared"), (T::Symlink, "long", &long),
        ];
        let image = |l: &[(T, &str, &str)]| {
            convert_tar_to_ext4(Cursor::new(layer(l)), Cursor::new(Vec::new()), &ConvertOptions::default()).unwrap().into_inner()
        };
        let (b, t) = (image(base), image(target));
        let mut br = crate::reader::Reader::new(Cursor::new(&b)).unwrap();
        let mut tr = crate::reader::Reader::new(Cursor::new(&t)).unwrap();
        let delta = crate::diff::diff_to_tar(&mut br, &mut tr, Vec::new(), &|_| false).unwrap();
        let base_tar = br.to_tar(Vec::new()).unwrap();

        // A deleted or replaced directory needs no whiteout for its children.
        let mut names = Vec::new();
        for e in tar::Archive::new(&delta[..]).entries().unwrap() {
            let e = e.unwrap();
            let n = String::from_utf8_lossy(&e.path_bytes()).into_owned();
            if n.contains(".wh.") {
                names.push(n);
            }
        }
        names.sort();
        assert_eq!(names, [".wh.gone", ".wh.gone2"]);

        assert_eq!(try_merge(vec![base_tar, delta]).unwrap(), tree(&t));
    }

    /// GLIDE-005: an opaque marker spelled unlike its directory's entry stamps that entry, and keeps what it says.
    #[test]
    fn glide_005_an_opaque_marker_in_another_spelling_keeps_the_directory() {
        for (dir, marker) in [("secret/", "./secret/.wh..wh..opq"), ("./secret", "secret/.wh..wh..opq"), ("/secret/", "secret//.wh..wh..opq")] {
            for entries in [[(dir, D), (marker, F)], [(marker, F), (dir, D)]] {
                let mut b = tar::Builder::new(Vec::new());
                for (path, kind) in entries {
                    let mut h = tar::Header::new_gnu();
                    h.set_entry_type(kind);
                    h.set_size(0);
                    h.set_mode(0o700);
                    h.set_uid(1000);
                    h.set_gid(1001);
                    h.as_old_mut().name[..path.len()].copy_from_slice(path.as_bytes());
                    h.set_cksum();
                    b.append(&h, &[][..]).unwrap();
                }
                let out = convert_layer_to_ext4(Cursor::new(b.into_inner().unwrap()), Cursor::new(Vec::new()), &ConvertOptions::default());
                let got = full_tree(&out.unwrap().into_inner());
                let attrs = Attrs { mode: 0o700, uid: 1000, gid: 1001, xattrs: BTreeMap::from([(OVERLAY_OPAQUE_XATTR.to_string(), "y".to_string())]) };
                assert_eq!(got, BTreeMap::from([("secret".to_string(), ("d".to_string(), attrs))]), "{dir} {marker}");
            }
        }
    }

    /// GLIDE-006: a whiteout that names no entry fails both filesystems of the single-layer conversion, and the flat one.
    #[test]
    fn glide_006_a_single_layer_refuses_a_whiteout_that_names_no_entry() {
        for marker in ["d/.wh.", "d/.wh..", "d/.wh...", "./.wh.", "d/.wh./"] {
            let l = layer(&[(D, "d/", ""), (F, "d/f", "1"), wh(marker)]);
            let opts = ConvertOptions::default();
            let kind = |r: io::Result<Cursor<Vec<u8>>>| r.map(|_| ()).unwrap_err().kind();
            assert_eq!(kind(convert_layer_to_ext4(Cursor::new(l.clone()), Cursor::new(Vec::new()), &opts)), io::ErrorKind::InvalidData, "{marker}");
            assert_eq!(kind(convert_layer_to_erofs(Cursor::new(l.clone()), Cursor::new(Vec::new()), &opts)), io::ErrorKind::InvalidData, "{marker}");
            assert_eq!(kind(convert_tar_to_ext4(Cursor::new(l), Cursor::new(Vec::new()), &opts)), io::ErrorKind::InvalidData, "{marker}");
        }
    }

    #[test]
    fn a_single_layer_refuses_an_opaque_root() {
        for marker in [".wh..wh..opq", "./.wh..wh..opq"] {
            let r = convert_layer_to_ext4(Cursor::new(layer(&[wh(marker)])), Cursor::new(Vec::new()), &ConvertOptions::default());
            assert_eq!(r.map(|_| ()).unwrap_err().kind(), io::ErrorKind::InvalidData, "{marker}");
        }
    }

    /// A layer that deletes a path and has it again: the entry wins, and a directory there hides the lower one.
    #[test]
    fn a_single_layer_that_deletes_and_recreates_a_path_keeps_the_new_one() {
        for entries in [[(D, "d/", ""), wh(".wh.d")], [wh(".wh.d"), (D, "d/", "")]] {
            let out = convert_layer_to_ext4(Cursor::new(layer(&entries)), Cursor::new(Vec::new()), &ConvertOptions::default());
            let got = full_tree(&out.unwrap().into_inner());
            assert_eq!(got["d"].1.xattrs.get(OVERLAY_OPAQUE_XATTR).map(String::as_str), Some("y"), "{entries:?}");
            assert_eq!(got["d"].0, "d");
        }
    }

    #[derive(Debug, Clone, PartialEq)]
    struct Attrs {
        mode: u16,
        uid: u32,
        gid: u32,
        xattrs: BTreeMap<String, String>,
    }

    impl Default for Attrs {
        fn default() -> Self {
            Attrs { mode: 0o755, uid: 0, gid: 0, xattrs: BTreeMap::new() }
        }
    }

    /// path → (`d`, `f:{content}`, `l:{target}` or `w` for a whiteout device, its attributes).
    type Tree = BTreeMap<String, (String, Attrs)>;

    fn full_tree(image: &[u8]) -> Tree {
        let mut r = crate::reader::Reader::new(Cursor::new(image)).unwrap();
        let mut out = Tree::new();
        for e in r.walk().unwrap() {
            if e.path == "lost+found" {
                continue;
            }
            let v = match e.mode & format::TYPE_MASK {
                format::S_IFDIR => "d".to_string(),
                format::S_IFLNK => format!("l:{}", e.symlink_target.unwrap()),
                format::S_IFCHR if (e.devmajor, e.devminor) == (0, 0) => "w".to_string(),
                _ => {
                    let inode = r.read_inode(e.inode_number).unwrap();
                    format!("f:{}", String::from_utf8(r.read_data(&inode).unwrap()).unwrap())
                }
            };
            let attrs = Attrs {
                mode: e.mode & !format::TYPE_MASK,
                uid: e.uid,
                gid: e.gid,
                xattrs: e.xattrs.into_iter().map(|(k, v)| (k, String::from_utf8(v).unwrap())).collect(),
            };
            out.insert(e.path, (v, attrs));
        }
        out
    }

    /// Random layers against the plain model that applies them one after another: merged, kept as overlayfs layers, and diffed.
    mod against_sequential_apply {
        use super::*;

        struct Rng(u64);
        impl Rng {
            fn new(seed: u64) -> Self {
                Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15))
            }
            fn below(&mut self, n: usize) -> usize {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                (self.0 % n as u64) as usize
            }
        }

        /// path → (type, content or symlink target, attributes). No attributes: a directory only its children imply.
        type Entries = BTreeMap<String, (T, String, Option<Attrs>)>;

        fn under(p: &str, dir: &str) -> bool {
            p.strip_prefix(dir).is_some_and(|r| r.starts_with('/'))
        }

        fn ancestors(p: &str) -> impl Iterator<Item = &str> {
            p.match_indices('/').map(|(i, _)| &p[..i])
        }

        fn attrs(rng: &mut Rng) -> Attrs {
            let mode = [0o600, 0o644, 0o755, 0o700, 0o4755][rng.below(5)];
            let xattrs = (rng.below(3) == 0).then(|| ("user.k".to_string(), format!("v{}", rng.below(3))));
            Attrs { mode, uid: [0, 1000][rng.below(2)], gid: [0, 1000][rng.below(2)], xattrs: xattrs.into_iter().collect() }
        }

        /// One of the spellings of a path.
        fn spell(rng: &mut Rng, path: &str, dir: bool) -> String {
            let prefix = ["", "./", "/"][rng.below(3)];
            let slash = if dir && rng.below(2) == 0 { "/" } else { "" };
            format!("{prefix}{path}{slash}")
        }

        fn append(b: &mut tar::Builder<Vec<u8>>, kind: T, path: &str, arg: &str, attrs: &Attrs) {
            let data: &[u8] = if kind == F { arg.as_bytes() } else { b"" };
            let pax: Vec<(String, &[u8])> = attrs.xattrs.iter().map(|(k, v)| (format!("SCHILY.xattr.{k}"), v.as_bytes())).collect();
            if !pax.is_empty() {
                b.append_pax_extensions(pax.iter().map(|(k, v)| (k.as_str(), *v))).unwrap();
            }
            let mut h = tar::Header::new_gnu();
            h.set_entry_type(kind);
            h.set_size(data.len() as u64);
            h.set_mode(u32::from(attrs.mode));
            h.set_uid(u64::from(attrs.uid));
            h.set_gid(u64::from(attrs.gid));
            h.as_old_mut().name[..path.len()].copy_from_slice(path.as_bytes());
            if matches!(kind, T::Link | T::Symlink) {
                h.set_link_name_literal(arg).unwrap();
            }
            h.set_cksum();
            b.append(&h, data).unwrap();
        }

        #[derive(Default, Debug)]
        struct Layer {
            entries: Entries,
            links: Vec<(String, String)>,
            whiteouts: Vec<String>,
            opaques: Vec<String>,
            /// A marker that names no entry: the layer must be refused.
            degenerate: Option<String>,
        }

        impl Layer {
            /// Add an entry, its parent directories with their own entry or without one; no entry sits under a non-directory.
            fn put(&mut self, rng: &mut Rng, path: &str, kind: T, arg: String) {
                for dir in ancestors(path) {
                    if self.entries.get(dir).is_none_or(|e| e.0 != D) {
                        let own = (rng.below(2) == 0).then(|| attrs(rng));
                        self.entries.insert(dir.to_string(), (D, String::new(), own));
                    }
                }
                if kind != D {
                    self.entries.retain(|p, _| !under(p, path));
                }
                self.entries.insert(path.to_string(), (kind, arg, Some(attrs(rng))));
            }

            /// What a runtime does: first the markers against the layers below, then the layer's own entries.
            fn apply(&self, fs: &mut Tree) {
                let below = fs.clone();
                for w in &self.whiteouts {
                    fs.retain(|p, _| p != w && !under(p, w));
                }
                for o in &self.opaques {
                    fs.retain(|p, _| !under(p, o));
                }
                for (path, (kind, arg, own)) in &self.entries {
                    let value = match *kind {
                        D => "d".to_string(),
                        T::Symlink => format!("l:{arg}"),
                        _ => format!("f:{arg}"),
                    };
                    if *kind != D {
                        fs.retain(|p, _| !under(p, path));
                    }
                    let mut own = match own {
                        Some(own) => own.clone(),
                        None => fs.get(path).filter(|e| e.0 == "d").map(|e| e.1.clone()).unwrap_or_default(),
                    };
                    if *kind == T::Symlink {
                        own.mode |= 0o777;
                    }
                    fs.insert(path.clone(), (value, own));
                }
                for (path, target) in &self.links {
                    let content = fs.get(target).unwrap_or_else(|| &below[target]).clone();
                    fs.retain(|p, _| !under(p, path));
                    fs.insert(path.clone(), content);
                }
            }

            /// Entries and markers in any order and spelling; hardlinks after the entries.
            fn tar(&self, rng: &mut Rng) -> Vec<u8> {
                let mut out: Vec<(T, String, String, Attrs)> = self
                    .entries
                    .iter()
                    .filter_map(|(p, (k, a, own))| own.clone().map(|own| (*k, p.clone(), a.clone(), own)))
                    .collect();
                let markers = self.whiteouts.iter().map(|w| match w.rsplit_once('/') {
                    Some((d, n)) => format!("{d}/.wh.{n}"),
                    None => format!(".wh.{w}"),
                });
                let opaques = self.opaques.iter().map(|o| format!("{o}/.wh..wh..opq"));
                out.extend(markers.chain(opaques).chain(self.degenerate.clone()).map(|m| (F, m, String::new(), Attrs::default())));
                for i in (1..out.len()).rev() {
                    out.swap(i, rng.below(i + 1));
                }
                for (p, t) in &self.links {
                    let at = out.len() - rng.below(1 + out.iter().rev().take_while(|e| e.1.contains(".wh.")).count());
                    out.insert(at, (T::Link, p.clone(), t.clone(), Attrs::default()));
                }
                let mut b = tar::Builder::new(Vec::new());
                for (kind, path, arg, own) in &out {
                    let path = spell(rng, path, *kind == D);
                    let arg = if *kind == T::Link { spell(rng, arg, false) } else { arg.clone() };
                    append(&mut b, *kind, &path, &arg, own);
                }
                b.into_inner().unwrap()
            }
        }

        fn path(rng: &mut Rng) -> String {
            let names = ["a", "ab", "b"];
            (0..=rng.below(3)).map(|_| names[rng.below(names.len())]).collect::<Vec<_>>().join("/")
        }

        /// `own_links`: hardlinks only to the layer's own files, as a layer that stays a layer can carry them.
        fn random_layer(rng: &mut Rng, below: &Tree, n: usize, own_links: bool) -> Layer {
            let mut l = Layer::default();
            for op in 0..=rng.below(5) {
                let existing: Vec<&String> = below.keys().collect();
                let p = if !existing.is_empty() && rng.below(2) == 0 { existing[rng.below(existing.len())].clone() } else { path(rng) };
                match rng.below(5) {
                    0 => l.put(rng, &p, F, format!("{n}.{op}")),
                    1 => l.put(rng, &p, D, String::new()),
                    2 => l.put(rng, &p, T::Symlink, format!("t{n}.{op}")),
                    3 => l.whiteouts.push(p),
                    _ => {
                        if rng.below(2) == 0 {
                            l.put(rng, &p, D, String::new());
                        }
                        l.opaques.push(p);
                    }
                }
            }
            // A marker sits in a directory: one of the layer's, or one below.
            let is_dir = |l: &Entries, p: &str| l.get(p).map_or_else(|| below.get(p).is_some_and(|e| e.0 == "d"), |e| e.0 == D);
            let in_dirs = |l: &Entries, p: &str| ancestors(p).all(|d| l.contains_key(d) || below.get(d).is_some_and(|e| e.0 == "d"));
            let entries = l.entries.clone();
            l.whiteouts.retain(|w| in_dirs(&entries, w));
            l.opaques.retain(|o| in_dirs(&entries, o) && (entries.contains_key(o) || is_dir(&entries, o)));
            for _ in 0..rng.below(3) {
                let mut now = below.clone();
                l.apply(&mut now);
                let files: Vec<String> = if own_links {
                    l.entries.iter().filter(|(_, e)| e.0 == F).map(|(p, _)| p.clone()).collect()
                } else {
                    let mut files: Vec<String> = now.iter().filter(|(_, e)| e.0.starts_with("f:")).map(|(p, _)| p.clone()).collect();
                    // A lower file this layer deletes by name and does not write again.
                    files.extend(below.iter().filter(|(p, e)| e.0.starts_with("f:") && l.whiteouts.contains(p) && !now.contains_key(*p)
                        && !l.entries.keys().any(|q| under(p, q) && l.entries[q].0 != D)).map(|(p, _)| p.clone()));
                    files
                };
                if files.is_empty() {
                    break;
                }
                let target = files[rng.below(files.len())].clone();
                let p = path(rng);
                // A link over its own target, or one that turns the target or a parent of it into something else, is not a layer.
                let taken = l.entries.keys().any(|q| *q == p || under(q, &p))
                    || ancestors(&p).any(|d| l.entries.get(d).is_some_and(|e| e.0 != D))
                    || l.links.iter().any(|(q, t)| *q == p || under(q, &p) || under(&p, q) || under(&p, t) || under(&target, q));
                if taken || p == target || under(&target, &p) || under(&p, &target) {
                    continue;
                }
                for dir in ancestors(&p) {
                    l.entries.entry(dir.to_string()).or_insert_with(|| (D, String::new(), Some(Attrs::default())));
                }
                l.links.push((p, target));
            }
            if rng.below(25) == 0 {
                let dir = ["", "a/", "./b/"][rng.below(3)];
                l.degenerate = Some(format!("{dir}{}", [".wh.", ".wh..", ".wh..."][rng.below(3)]));
            }
            l
        }

        /// Run `case` on every seed, and report how many fail and the first.
        fn every_seed(case: impl Fn(u64) -> Result<(), String>) {
            let failures: Vec<String> = (1..=4000).filter_map(|seed| case(seed).err().map(|e| format!("seed {seed}: {e}"))).collect();
            assert!(failures.is_empty(), "{} of 4000 seeds fail; {}", failures.len(), failures[0]);
        }

        fn same(got: io::Result<Tree>, expect: &Tree, log: &str) -> Result<(), String> {
            let got = got.map_err(|e| format!("{e}\n{log}"))?;
            (got == *expect).then_some(()).ok_or_else(|| format!("got {got:?}\nwant {expect:?}\n{log}"))
        }

        fn refused(got: io::Result<Tree>, log: &str) -> Result<(), String> {
            match got {
                Err(e) if e.kind() == io::ErrorKind::InvalidData => Ok(()),
                other => Err(format!("a marker that names no entry gave {other:?}\n{log}")),
            }
        }

        #[test]
        fn merged_layers_equal_sequential_apply() {
            every_seed(|seed| {
                let mut rng = Rng::new(seed);
                let (mut model, mut tars, mut log) = (Tree::new(), Vec::new(), String::new());
                let mut degenerate = false;
                for n in 0..2 + rng.below(4) {
                    let l = random_layer(&mut rng, &model, n, false);
                    l.apply(&mut model);
                    log += &format!("{l:?}\n");
                    degenerate |= l.degenerate.is_some();
                    tars.push(Cursor::new(l.tar(&mut rng)));
                }
                let got = convert_oci_layers_to_ext4(&mut tars, Cursor::new(Vec::new()), &ConvertOptions::default())
                    .map(|out| full_tree(&out.into_inner()));
                if degenerate { refused(got, &log) } else { same(got, &model, &log) }
            });
        }

        /// What overlayfs shows with `upper` over `lower`.
        fn overlay(lower: &Tree, upper: &Tree) -> Tree {
            let hides = |d: &str| upper.get(d).is_some_and(|e| e.0 != "d" || e.1.xattrs.contains_key(OVERLAY_OPAQUE_XATTR));
            let mut out: Tree = lower.iter().filter(|(p, _)| !ancestors(p).any(hides)).map(|(p, e)| (p.clone(), e.clone())).collect();
            for (path, entry) in upper {
                out.remove(path);
                if entry.0 != "w" {
                    let mut entry = entry.clone();
                    entry.1.xattrs.remove(OVERLAY_OPAQUE_XATTR);
                    out.insert(path.clone(), entry);
                }
            }
            out
        }

        #[test]
        fn a_single_layer_over_its_base_equals_sequential_apply() {
            every_seed(|seed| {
                let mut rng = Rng::new(seed);
                let mut lower = Tree::new();
                for n in 0..1 + rng.below(3) {
                    random_layer(&mut rng, &lower, n, false).apply(&mut lower);
                }
                let l = random_layer(&mut rng, &lower, 9, true);
                let mut model = lower.clone();
                l.apply(&mut model);
                let log = format!("lower {lower:?}\n{l:?}");
                let tar = Cursor::new(l.tar(&mut rng));
                let got = convert_layer_to_ext4(tar, Cursor::new(Vec::new()), &ConvertOptions::default())
                    .map(|out| overlay(&lower, &full_tree(&out.into_inner())));
                if l.degenerate.is_some() {
                    return refused(got, &log);
                }
                // A directory the layer only implies has no attributes of its own to show: overlayfs takes the upper one's.
                let got = got.map(|mut got| {
                    for (path, entry) in &mut got {
                        if entry.0 == "d" && l.entries.get(path).is_none_or(|e| e.2.is_none())
                            && let Some(want) = model.get(path)
                        {
                            entry.1 = want.1.clone();
                        }
                    }
                    got
                });
                same(got, &model, &log)
            });
        }

        /// A tar of exactly `tree`; with `links`, some files are one inode under two names (the tree is changed to say so).
        fn tree_tar(rng: &mut Rng, tree: &mut Tree) -> Vec<u8> {
            let mut b = tar::Builder::new(Vec::new());
            let mut firsts: Vec<String> = Vec::new();
            let paths: Vec<String> = tree.keys().cloned().collect();
            for path in paths {
                let (value, own) = tree[&path].clone();
                let (kind, arg) = match value.split_once(':') {
                    Some(("l", target)) => (T::Symlink, target.to_string()),
                    Some((_, content)) => (F, content.to_string()),
                    None => (D, String::new()),
                };
                if kind == F && !firsts.is_empty() && rng.below(3) == 0 {
                    let first = firsts[rng.below(firsts.len())].clone();
                    tree.insert(path.clone(), tree[&first].clone());
                    append(&mut b, T::Link, &path, &first, &own);
                    continue;
                }
                if kind == F {
                    firsts.push(path.clone());
                }
                append(&mut b, kind, &path, &arg, &own);
            }
            b.into_inner().unwrap()
        }

        /// The names that share an inode with each path.
        fn names(image: &[u8]) -> BTreeMap<String, Vec<String>> {
            let entries = crate::reader::Reader::new(Cursor::new(image)).unwrap().walk().unwrap();
            entries
                .iter()
                .filter(|e| e.mode & format::TYPE_MASK == format::S_IFREG)
                .map(|e| {
                    let mut names: Vec<String> = entries.iter().filter(|o| o.inode_number == e.inode_number).map(|o| o.path.clone()).collect();
                    names.sort();
                    (e.path.clone(), names)
                })
                .collect()
        }

        /// Base plus delta is the target. Every image has every mtime 0, and most contents have one length: a change the metadata
        /// does not show is the common case here.
        #[test]
        fn a_diff_merged_on_its_base_equals_the_target() {
            every_seed(|seed| {
                let mut rng = Rng::new(seed);
                let mut tree = Tree::new();
                for n in 0..1 + rng.below(3) {
                    random_layer(&mut rng, &tree, n, false).apply(&mut tree);
                }
                let image = |tar: Vec<u8>| {
                    let out = convert_tar_to_ext4(Cursor::new(tar), Cursor::new(Vec::new()), &ConvertOptions::default());
                    out.unwrap().into_inner()
                };
                let mut base_tree = tree.clone();
                let base = image(tree_tar(&mut rng, &mut base_tree));
                let mut target_tree = base_tree.clone();
                for entry in target_tree.values_mut() {
                    // Edits that change nothing but the content, or nothing but one attribute.
                    match (entry.0.starts_with("f:"), rng.below(6)) {
                        (true, 0) => entry.0 = format!("f:{}.{}", rng.below(8), rng.below(8)),
                        (_, 1) if entry.0.as_bytes()[0] != b'l' => entry.1 = attrs(&mut rng),
                        _ => {}
                    }
                }
                if rng.below(2) == 0 {
                    random_layer(&mut rng, &target_tree.clone(), 9, false).apply(&mut target_tree);
                }
                let target = image(tree_tar(&mut rng, &mut target_tree));

                let mut br = crate::reader::Reader::new(Cursor::new(&base)).unwrap();
                let mut tr = crate::reader::Reader::new(Cursor::new(&target)).unwrap();
                // Told the truth about which blocks are alike, as GlideFS tells it, on half the seeds.
                let knows = rng.below(2) == 0;
                let same_block = |at: u64| {
                    let at = at as usize..at as usize + 4096;
                    knows && base.get(at.clone()) == target.get(at)
                };
                let delta = crate::diff::diff_to_tar(&mut br, &mut tr, Vec::new(), &same_block).map_err(|e| e.to_string())?;
                let mut layers = [Cursor::new(br.to_tar(Vec::new()).unwrap()), Cursor::new(delta)];
                let log = format!("base {base_tree:?}\ntarget {target_tree:?}");
                let merged = convert_oci_layers_to_ext4(&mut layers, Cursor::new(Vec::new()), &ConvertOptions::default())
                    .map_err(|e| format!("{e}\n{log}"))?
                    .into_inner();
                same(Ok(full_tree(&merged)), &full_tree(&target), &log)?;
                let (got, want) = (names(&merged), names(&target));
                (got == want).then_some(()).ok_or_else(|| format!("hardlinks: got {got:?}\nwant {want:?}\n{log}"))
            });
        }
    }
}
