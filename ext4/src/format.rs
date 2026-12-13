/// On-disk ext4 format types.
///
/// All structs are little-endian binary, with both write (serialization) and
/// read (parsing) methods for the OCI bridge's bidirectional support.
///
/// Reference: https://ext4.wiki.kernel.org/index.php/Ext4_Disk_Layout
/// Ported from: github.com/Microsoft/hcsshim/ext4/internal/format
use std::collections::BTreeMap;
use std::io::{self, Write};

// ---- Mode constants (POSIX file type + permission bits) ----

pub const S_IXOTH: u16 = 0x1;
pub const S_IWOTH: u16 = 0x2;
pub const S_IROTH: u16 = 0x4;
pub const S_IXGRP: u16 = 0x8;
pub const S_IWGRP: u16 = 0x10;
pub const S_IRGRP: u16 = 0x20;
pub const S_IXUSR: u16 = 0x40;
pub const S_IWUSR: u16 = 0x80;
pub const S_IRUSR: u16 = 0x100;
pub const S_ISVTX: u16 = 0x200;
pub const S_ISGID: u16 = 0x400;
pub const S_ISUID: u16 = 0x800;
pub const S_IFIFO: u16 = 0x1000;
pub const S_IFCHR: u16 = 0x2000;
pub const S_IFDIR: u16 = 0x4000;
pub const S_IFBLK: u16 = 0x6000;
pub const S_IFREG: u16 = 0x8000;
pub const S_IFLNK: u16 = 0xA000;
pub const S_IFSOCK: u16 = 0xC000;

pub const TYPE_MASK: u16 = 0xF000;

// ---- Inode number ----

pub type InodeNumber = u32;

pub const INODE_ROOT: InodeNumber = 2;

// ---- File type (used in directory entries) ----

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FileType {
    Unknown = 0,
    Regular = 1,
    Directory = 2,
    Character = 3,
    Block = 4,
    Fifo = 5,
    Socket = 6,
    SymbolicLink = 7,
}

pub fn mode_to_file_type(mode: u16) -> FileType {
    match mode & TYPE_MASK {
        S_IFREG => FileType::Regular,
        S_IFDIR => FileType::Directory,
        S_IFCHR => FileType::Character,
        S_IFBLK => FileType::Block,
        S_IFIFO => FileType::Fifo,
        S_IFSOCK => FileType::Socket,
        S_IFLNK => FileType::SymbolicLink,
        _ => FileType::Unknown,
    }
}

// ---- Inode flags ----

bitflags::bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct InodeFlags: u32 {
        const SECRM              = 0x1;
        const UNRM               = 0x2;
        const COMPRESSED         = 0x4;
        const SYNC               = 0x8;
        const IMMUTABLE          = 0x10;
        const APPEND             = 0x20;
        const NO_DUMP            = 0x40;
        const NO_ATIME           = 0x80;
        const DIRTY_COMPRESSED   = 0x100;
        const COMPRESSED_CLUSTERS = 0x200;
        const NO_COMPRESS        = 0x400;
        const ENCRYPTED          = 0x800;
        const HASHED_INDEX       = 0x1000;
        const MAGIC              = 0x2000;
        const JOURNAL_DATA       = 0x4000;
        const NO_TAIL            = 0x8000;
        const DIR_SYNC           = 0x10000;
        const TOP_DIR            = 0x20000;
        const HUGE_FILE          = 0x40000;
        const EXTENTS            = 0x80000;
        const EA_INODE           = 0x200000;
        const EOF_BLOCKS         = 0x400000;
        const SNAPFILE           = 0x01000000;
        const SNAPFILE_DELETED   = 0x04000000;
        const SNAPFILE_SHRUNK    = 0x08000000;
        const INLINE_DATA        = 0x10000000;
        const PROJECT_INHERIT    = 0x20000000;
        const RESERVED           = 0x80000000;
    }
}

// ---- Feature flags ----

bitflags::bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct CompatFeature: u32 {
        const DIR_PREALLOC   = 0x1;
        const IMAGIC_INODES  = 0x2;
        const HAS_JOURNAL    = 0x4;
        const EXT_ATTR       = 0x8;
        const RESIZE_INODE   = 0x10;
        const DIR_INDEX      = 0x20;
        const LAZY_BG        = 0x40;
        const EXCLUDE_INODE  = 0x80;
        const EXCLUDE_BITMAP = 0x100;
        const SPARSE_SUPER2  = 0x200;
    }
}

bitflags::bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct IncompatFeature: u32 {
        const COMPRESSION = 0x1;
        const FILETYPE    = 0x2;
        const RECOVER     = 0x4;
        const JOURNAL_DEV = 0x8;
        const META_BG     = 0x10;
        const EXTENTS     = 0x40;
        const BIT64       = 0x80;
        const MMP         = 0x100;
        const FLEX_BG     = 0x200;
        const EA_INODE    = 0x400;
        const DIRDATA     = 0x1000;
        const CSUM_SEED   = 0x2000;
        const LARGEDIR    = 0x4000;
        const INLINE_DATA = 0x8000;
        const ENCRYPT     = 0x10000;
    }
}

bitflags::bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct RoCompatFeature: u32 {
        const SPARSE_SUPER   = 0x1;
        const LARGE_FILE     = 0x2;
        const BTREE_DIR      = 0x4;
        const HUGE_FILE      = 0x8;
        const GDT_CSUM       = 0x10;
        const DIR_NLINK      = 0x20;
        const EXTRA_ISIZE    = 0x40;
        const HAS_SNAPSHOT    = 0x80;
        const QUOTA           = 0x100;
        const BIGALLOC        = 0x200;
        const METADATA_CSUM   = 0x400;
        const REPLICA         = 0x800;
        const READONLY        = 0x1000;
        const PROJECT         = 0x2000;
    }
}

// ---- SuperBlock ----

pub const SUPER_BLOCK_MAGIC: u16 = 0xef53;

/// SuperBlock at offset 1024 in block 0. Total 1024 bytes.
pub struct SuperBlock {
    pub inodes_count: u32,
    pub blocks_count_low: u32,
    pub r_blocks_count_low: u32,
    pub free_blocks_count_low: u32,
    pub free_inodes_count: u32,
    pub first_data_block: u32,
    pub log_block_size: u32,
    pub log_cluster_size: u32,
    pub blocks_per_group: u32,
    pub clusters_per_group: u32,
    pub inodes_per_group: u32,
    pub mtime: u32,
    pub wtime: u32,
    pub mount_count: u16,
    pub max_mount_count: u16,
    pub magic: u16,
    pub state: u16,
    pub errors: u16,
    pub minor_revision_level: u16,
    pub last_check: u32,
    pub check_interval: u32,
    pub creator_os: u32,
    pub revision_level: u32,
    pub default_reserved_uid: u16,
    pub default_reserved_gid: u16,
    pub first_inode: u32,
    pub inode_size: u16,
    pub block_group_nr: u16,
    pub feature_compat: CompatFeature,
    pub feature_incompat: IncompatFeature,
    pub feature_ro_compat: RoCompatFeature,
    pub uuid: [u8; 16],
    pub volume_name: [u8; 16],
    pub last_mounted: [u8; 64],
    pub algorithm_usage_bitmap: u32,
    pub prealloc_blocks: u8,
    pub prealloc_dir_blocks: u8,
    pub reserved_gdt_blocks: u16,
    pub journal_uuid: [u8; 16],
    pub journal_inum: u32,
    pub journal_dev: u32,
    pub last_orphan: u32,
    pub hash_seed: [u32; 4],
    pub def_hash_version: u8,
    pub journal_backup_type: u8,
    pub desc_size: u16,
    pub default_mount_opts: u32,
    pub first_meta_bg: u32,
    pub mkfs_time: u32,
    pub journal_blocks: [u32; 17],
    pub blocks_count_high: u32,
    pub r_blocks_count_high: u32,
    pub free_blocks_count_high: u32,
    pub min_extra_isize: u16,
    pub want_extra_isize: u16,
    pub flags: u32,
    pub raid_stride: u16,
    pub mmp_interval: u16,
    pub mmp_block: u64,
    pub raid_stripe_width: u32,
    pub log_groups_per_flex: u8,
    pub checksum_type: u8,
    pub reserved_pad: u16,
    pub kbytes_written: u64,
    pub snapshot_inum: u32,
    pub snapshot_id: u32,
    pub snapshot_r_blocks_count: u64,
    pub snapshot_list: u32,
    pub error_count: u32,
    pub first_error_time: u32,
    pub first_error_inode: u32,
    pub first_error_block: u64,
    pub first_error_func: [u8; 32],
    pub first_error_line: u32,
    pub last_error_time: u32,
    pub last_error_inode: u32,
    pub last_error_line: u32,
    pub last_error_block: u64,
    pub last_error_func: [u8; 32],
    pub mount_opts: [u8; 64],
    pub user_quota_inum: u32,
    pub group_quota_inum: u32,
    pub overhead_blocks: u32,
    pub backup_bgs: [u32; 2],
    pub encrypt_algos: [u8; 4],
    pub encrypt_pw_salt: [u8; 16],
    pub lpf_inode: u32,
    pub project_quota_inum: u32,
    pub checksum_seed: u32,
    pub wtime_high: u8,
    pub mtime_high: u8,
    pub mkfs_time_high: u8,
    pub lastcheck_high: u8,
    pub first_error_time_high: u8,
    pub last_error_time_high: u8,
    pub pad: [u8; 2],
    pub reserved: [u32; 96],
    pub checksum: u32,
}

impl Default for SuperBlock {
    fn default() -> Self {
        Self {
            inodes_count: 0,
            blocks_count_low: 0,
            r_blocks_count_low: 0,
            free_blocks_count_low: 0,
            free_inodes_count: 0,
            first_data_block: 0,
            log_block_size: 0,
            log_cluster_size: 0,
            blocks_per_group: 0,
            clusters_per_group: 0,
            inodes_per_group: 0,
            mtime: 0,
            wtime: 0,
            mount_count: 0,
            max_mount_count: 0,
            magic: SUPER_BLOCK_MAGIC,
            state: 0,
            errors: 0,
            minor_revision_level: 0,
            last_check: 0,
            check_interval: 0,
            creator_os: 0,
            revision_level: 0,
            default_reserved_uid: 0,
            default_reserved_gid: 0,
            first_inode: 0,
            inode_size: 0,
            block_group_nr: 0,
            feature_compat: CompatFeature::empty(),
            feature_incompat: IncompatFeature::empty(),
            feature_ro_compat: RoCompatFeature::empty(),
            uuid: [0; 16],
            volume_name: [0; 16],
            last_mounted: [0; 64],
            algorithm_usage_bitmap: 0,
            prealloc_blocks: 0,
            prealloc_dir_blocks: 0,
            reserved_gdt_blocks: 0,
            journal_uuid: [0; 16],
            journal_inum: 0,
            journal_dev: 0,
            last_orphan: 0,
            hash_seed: [0; 4],
            def_hash_version: 0,
            journal_backup_type: 0,
            desc_size: 0,
            default_mount_opts: 0,
            first_meta_bg: 0,
            mkfs_time: 0,
            journal_blocks: [0; 17],
            blocks_count_high: 0,
            r_blocks_count_high: 0,
            free_blocks_count_high: 0,
            min_extra_isize: 0,
            want_extra_isize: 0,
            flags: 0,
            raid_stride: 0,
            mmp_interval: 0,
            mmp_block: 0,
            raid_stripe_width: 0,
            log_groups_per_flex: 0,
            checksum_type: 0,
            reserved_pad: 0,
            kbytes_written: 0,
            snapshot_inum: 0,
            snapshot_id: 0,
            snapshot_r_blocks_count: 0,
            snapshot_list: 0,
            error_count: 0,
            first_error_time: 0,
            first_error_inode: 0,
            first_error_block: 0,
            first_error_func: [0; 32],
            first_error_line: 0,
            last_error_time: 0,
            last_error_inode: 0,
            last_error_line: 0,
            last_error_block: 0,
            last_error_func: [0; 32],
            mount_opts: [0; 64],
            user_quota_inum: 0,
            group_quota_inum: 0,
            overhead_blocks: 0,
            backup_bgs: [0; 2],
            encrypt_algos: [0; 4],
            encrypt_pw_salt: [0; 16],
            lpf_inode: 0,
            project_quota_inum: 0,
            checksum_seed: 0,
            wtime_high: 0,
            mtime_high: 0,
            mkfs_time_high: 0,
            lastcheck_high: 0,
            first_error_time_high: 0,
            last_error_time_high: 0,
            pad: [0; 2],
            reserved: [0; 96],
            checksum: 0,
        }
    }
}

impl SuperBlock {
    /// Serialize to exactly 1024 bytes, little-endian.
    pub fn write_to(&self, w: &mut impl Write) -> io::Result<()> {
        w.write_all(&self.inodes_count.to_le_bytes())?;
        w.write_all(&self.blocks_count_low.to_le_bytes())?;
        w.write_all(&self.r_blocks_count_low.to_le_bytes())?;
        w.write_all(&self.free_blocks_count_low.to_le_bytes())?;
        w.write_all(&self.free_inodes_count.to_le_bytes())?;
        w.write_all(&self.first_data_block.to_le_bytes())?;
        w.write_all(&self.log_block_size.to_le_bytes())?;
        w.write_all(&self.log_cluster_size.to_le_bytes())?;
        w.write_all(&self.blocks_per_group.to_le_bytes())?;
        w.write_all(&self.clusters_per_group.to_le_bytes())?;
        w.write_all(&self.inodes_per_group.to_le_bytes())?;
        w.write_all(&self.mtime.to_le_bytes())?;
        w.write_all(&self.wtime.to_le_bytes())?;
        w.write_all(&self.mount_count.to_le_bytes())?;
        w.write_all(&self.max_mount_count.to_le_bytes())?;
        w.write_all(&self.magic.to_le_bytes())?;
        w.write_all(&self.state.to_le_bytes())?;
        w.write_all(&self.errors.to_le_bytes())?;
        w.write_all(&self.minor_revision_level.to_le_bytes())?;
        w.write_all(&self.last_check.to_le_bytes())?;
        w.write_all(&self.check_interval.to_le_bytes())?;
        w.write_all(&self.creator_os.to_le_bytes())?;
        w.write_all(&self.revision_level.to_le_bytes())?;
        w.write_all(&self.default_reserved_uid.to_le_bytes())?;
        w.write_all(&self.default_reserved_gid.to_le_bytes())?;
        w.write_all(&self.first_inode.to_le_bytes())?;
        w.write_all(&self.inode_size.to_le_bytes())?;
        w.write_all(&self.block_group_nr.to_le_bytes())?;
        w.write_all(&self.feature_compat.bits().to_le_bytes())?;
        w.write_all(&self.feature_incompat.bits().to_le_bytes())?;
        w.write_all(&self.feature_ro_compat.bits().to_le_bytes())?;
        w.write_all(&self.uuid)?;
        w.write_all(&self.volume_name)?;
        w.write_all(&self.last_mounted)?;
        w.write_all(&self.algorithm_usage_bitmap.to_le_bytes())?;
        w.write_all(&[self.prealloc_blocks])?;
        w.write_all(&[self.prealloc_dir_blocks])?;
        w.write_all(&self.reserved_gdt_blocks.to_le_bytes())?;
        w.write_all(&self.journal_uuid)?;
        w.write_all(&self.journal_inum.to_le_bytes())?;
        w.write_all(&self.journal_dev.to_le_bytes())?;
        w.write_all(&self.last_orphan.to_le_bytes())?;
        for s in &self.hash_seed {
            w.write_all(&s.to_le_bytes())?;
        }
        w.write_all(&[self.def_hash_version])?;
        w.write_all(&[self.journal_backup_type])?;
        w.write_all(&self.desc_size.to_le_bytes())?;
        w.write_all(&self.default_mount_opts.to_le_bytes())?;
        w.write_all(&self.first_meta_bg.to_le_bytes())?;
        w.write_all(&self.mkfs_time.to_le_bytes())?;
        for b in &self.journal_blocks {
            w.write_all(&b.to_le_bytes())?;
        }
        w.write_all(&self.blocks_count_high.to_le_bytes())?;
        w.write_all(&self.r_blocks_count_high.to_le_bytes())?;
        w.write_all(&self.free_blocks_count_high.to_le_bytes())?;
        w.write_all(&self.min_extra_isize.to_le_bytes())?;
        w.write_all(&self.want_extra_isize.to_le_bytes())?;
        w.write_all(&self.flags.to_le_bytes())?;
        w.write_all(&self.raid_stride.to_le_bytes())?;
        w.write_all(&self.mmp_interval.to_le_bytes())?;
        w.write_all(&self.mmp_block.to_le_bytes())?;
        w.write_all(&self.raid_stripe_width.to_le_bytes())?;
        w.write_all(&[self.log_groups_per_flex])?;
        w.write_all(&[self.checksum_type])?;
        w.write_all(&self.reserved_pad.to_le_bytes())?;
        w.write_all(&self.kbytes_written.to_le_bytes())?;
        w.write_all(&self.snapshot_inum.to_le_bytes())?;
        w.write_all(&self.snapshot_id.to_le_bytes())?;
        w.write_all(&self.snapshot_r_blocks_count.to_le_bytes())?;
        w.write_all(&self.snapshot_list.to_le_bytes())?;
        w.write_all(&self.error_count.to_le_bytes())?;
        w.write_all(&self.first_error_time.to_le_bytes())?;
        w.write_all(&self.first_error_inode.to_le_bytes())?;
        w.write_all(&self.first_error_block.to_le_bytes())?;
        w.write_all(&self.first_error_func)?;
        w.write_all(&self.first_error_line.to_le_bytes())?;
        w.write_all(&self.last_error_time.to_le_bytes())?;
        w.write_all(&self.last_error_inode.to_le_bytes())?;
        w.write_all(&self.last_error_line.to_le_bytes())?;
        w.write_all(&self.last_error_block.to_le_bytes())?;
        w.write_all(&self.last_error_func)?;
        w.write_all(&self.mount_opts)?;
        w.write_all(&self.user_quota_inum.to_le_bytes())?;
        w.write_all(&self.group_quota_inum.to_le_bytes())?;
        w.write_all(&self.overhead_blocks.to_le_bytes())?;
        for b in &self.backup_bgs {
            w.write_all(&b.to_le_bytes())?;
        }
        w.write_all(&self.encrypt_algos)?;
        w.write_all(&self.encrypt_pw_salt)?;
        w.write_all(&self.lpf_inode.to_le_bytes())?;
        w.write_all(&self.project_quota_inum.to_le_bytes())?;
        w.write_all(&self.checksum_seed.to_le_bytes())?;
        w.write_all(&[self.wtime_high])?;
        w.write_all(&[self.mtime_high])?;
        w.write_all(&[self.mkfs_time_high])?;
        w.write_all(&[self.lastcheck_high])?;
        w.write_all(&[self.first_error_time_high])?;
        w.write_all(&[self.last_error_time_high])?;
        w.write_all(&self.pad)?;
        for r in &self.reserved {
            w.write_all(&r.to_le_bytes())?;
        }
        w.write_all(&self.checksum.to_le_bytes())?;
        Ok(())
    }
}

// ---- Group Descriptor (32 bytes) ----

#[derive(Default, Clone)]
pub struct GroupDescriptor {
    pub block_bitmap_low: u32,
    pub inode_bitmap_low: u32,
    pub inode_table_low: u32,
    pub free_blocks_count_low: u16,
    pub free_inodes_count_low: u16,
    pub used_dirs_count_low: u16,
    pub flags: u16,
    pub exclude_bitmap_low: u32,
    pub block_bitmap_csum_low: u16,
    pub inode_bitmap_csum_low: u16,
    pub itable_unused_low: u16,
    pub checksum: u16,
}

pub const GROUP_DESCRIPTOR_SIZE: usize = 32;

impl GroupDescriptor {
    pub fn write_to(&self, w: &mut impl Write) -> io::Result<()> {
        w.write_all(&self.block_bitmap_low.to_le_bytes())?;
        w.write_all(&self.inode_bitmap_low.to_le_bytes())?;
        w.write_all(&self.inode_table_low.to_le_bytes())?;
        w.write_all(&self.free_blocks_count_low.to_le_bytes())?;
        w.write_all(&self.free_inodes_count_low.to_le_bytes())?;
        w.write_all(&self.used_dirs_count_low.to_le_bytes())?;
        w.write_all(&self.flags.to_le_bytes())?;
        w.write_all(&self.exclude_bitmap_low.to_le_bytes())?;
        w.write_all(&self.block_bitmap_csum_low.to_le_bytes())?;
        w.write_all(&self.inode_bitmap_csum_low.to_le_bytes())?;
        w.write_all(&self.itable_unused_low.to_le_bytes())?;
        w.write_all(&self.checksum.to_le_bytes())?;
        Ok(())
    }
}

// ---- On-disk Inode (256 bytes) ----

pub const INODE_SIZE: usize = 256;
/// Number of used bytes in the inode struct (up to and including CrtimeExtra).
pub const INODE_USED_SIZE: usize = 152;
pub const INODE_EXTRA_SIZE: usize = INODE_SIZE - INODE_USED_SIZE;
pub const INODE_DATA_SIZE: usize = 60;
pub const MAX_LINKS: u32 = 65000;

/// Write a single on-disk inode (256 bytes) to the writer.
///
/// `block` is the 60-byte inline data area (extent tree, symlink target, or device info).
/// `xattr_inline` is the extra inode space used for inline xattrs (up to INODE_EXTRA_SIZE).
#[allow(clippy::too_many_arguments)]
pub fn write_inode(
    w: &mut impl Write,
    mode: u16,
    uid: u32,
    gid: u32,
    size: i64,
    atime: u64,
    ctime: u64,
    mtime: u64,
    crtime: u64,
    links_count: u32,
    blocks_low: u32,
    flags: InodeFlags,
    xattr_block_low: u32,
    block: &[u8],
    xattr_inline: &[u8],
) -> io::Result<()> {
    #[allow(clippy::cast_possible_truncation)]
    let extra_isize = (INODE_USED_SIZE - 128) as u16; // 152-128=24 fits in u16
    #[allow(clippy::cast_possible_truncation)]
    let uid_u16 = uid as u16; // uid low 16 bits

    w.write_all(&mode.to_le_bytes())?;
    w.write_all(&uid_u16.to_le_bytes())?; // uid low
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let size_u32 = size as u32; // typical files fit in u32, sizes are non-negative
    w.write_all(&size_u32.to_le_bytes())?; // size low
    #[allow(clippy::cast_possible_truncation)]
    let atime_u32 = atime as u32; // timestamp fits in u32 (32-bit UNIX time)
    w.write_all(&atime_u32.to_le_bytes())?;
    #[allow(clippy::cast_possible_truncation)]
    let ctime_u32 = ctime as u32; // timestamp fits in u32
    w.write_all(&ctime_u32.to_le_bytes())?;
    #[allow(clippy::cast_possible_truncation)]
    let mtime_u32 = mtime as u32; // timestamp fits in u32
    w.write_all(&mtime_u32.to_le_bytes())?;
    w.write_all(&0u32.to_le_bytes())?; // dtime
    #[allow(clippy::cast_possible_truncation)]
    let gid_u16 = gid as u16; // gid low 16 bits
    w.write_all(&gid_u16.to_le_bytes())?; // gid low
    #[allow(clippy::cast_possible_truncation)]
    let links_u16 = links_count as u16; // link count fits in u16
    w.write_all(&links_u16.to_le_bytes())?;
    w.write_all(&blocks_low.to_le_bytes())?;
    w.write_all(&flags.bits().to_le_bytes())?;
    w.write_all(&0u32.to_le_bytes())?; // version

    // Block[60] — inline data or extent tree
    let mut block_buf = [0u8; INODE_DATA_SIZE];
    let copy_len = block.len().min(INODE_DATA_SIZE);
    block_buf[..copy_len].copy_from_slice(&block[..copy_len]);
    w.write_all(&block_buf)?;

    w.write_all(&0u32.to_le_bytes())?; // generation
    w.write_all(&xattr_block_low.to_le_bytes())?;
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let size_high = (size >> 32) as u32; // size high 32 bits, sizes are non-negative
    w.write_all(&size_high.to_le_bytes())?; // size high
    w.write_all(&0u32.to_le_bytes())?; // obsolete_fragment_addr
    w.write_all(&0u16.to_le_bytes())?; // blocks high
    w.write_all(&0u16.to_le_bytes())?; // xattr block high
    w.write_all(&((uid >> 16) as u16).to_le_bytes())?; // uid high
    w.write_all(&((gid >> 16) as u16).to_le_bytes())?; // gid high
    w.write_all(&0u16.to_le_bytes())?; // checksum low
    w.write_all(&0u16.to_le_bytes())?; // reserved
    w.write_all(&extra_isize.to_le_bytes())?;
    w.write_all(&0u16.to_le_bytes())?; // checksum high
    w.write_all(&((ctime >> 32) as u32).to_le_bytes())?; // ctime extra
    w.write_all(&((mtime >> 32) as u32).to_le_bytes())?; // mtime extra
    w.write_all(&((atime >> 32) as u32).to_le_bytes())?; // atime extra
    #[allow(clippy::cast_possible_truncation)]
    let crtime_u32 = crtime as u32; // crtime fits in u32
    w.write_all(&crtime_u32.to_le_bytes())?;
    w.write_all(&((crtime >> 32) as u32).to_le_bytes())?; // crtime extra
    // That's INODE_USED_SIZE = 152 bytes written.
    // Note: version_high and projid live in the extra inode space and are
    // covered by xattr_inline data/padding below (matching Go's Truncate).

    // Extra inode space — xattr inline data or zeros.
    let mut extra = [0u8; INODE_EXTRA_SIZE];
    let xattr_copy = xattr_inline.len().min(INODE_EXTRA_SIZE);
    extra[..xattr_copy].copy_from_slice(&xattr_inline[..xattr_copy]);
    w.write_all(&extra)?;
    // Total: 256 bytes.
    Ok(())
}

/// Write a zero (empty) inode slot.
pub fn write_zero_inode(w: &mut impl Write) -> io::Result<()> {
    w.write_all(&[0u8; INODE_SIZE])
}

// ---- Extent structures ----

pub const EXTENT_HEADER_MAGIC: u16 = 0xf30a;
pub const EXTENT_NODE_SIZE: usize = 12;

pub fn write_extent_header(
    w: &mut impl Write,
    entries: u16,
    max: u16,
    depth: u16,
) -> io::Result<()> {
    w.write_all(&EXTENT_HEADER_MAGIC.to_le_bytes())?;
    w.write_all(&entries.to_le_bytes())?;
    w.write_all(&max.to_le_bytes())?;
    w.write_all(&depth.to_le_bytes())?;
    w.write_all(&0u32.to_le_bytes())?; // generation
    Ok(())
}

pub fn write_extent_leaf(
    w: &mut impl Write,
    block: u32,
    length: u16,
    start: u32,
) -> io::Result<()> {
    w.write_all(&block.to_le_bytes())?;
    w.write_all(&length.to_le_bytes())?;
    w.write_all(&0u16.to_le_bytes())?; // start_high
    w.write_all(&start.to_le_bytes())?;
    Ok(())
}

pub fn write_extent_index(w: &mut impl Write, block: u32, leaf_low: u32) -> io::Result<()> {
    w.write_all(&block.to_le_bytes())?;
    w.write_all(&leaf_low.to_le_bytes())?;
    w.write_all(&0u16.to_le_bytes())?; // leaf_high
    w.write_all(&0u16.to_le_bytes())?; // unused
    Ok(())
}

// ---- Directory entry ----

/// Size of the fixed portion of a directory entry (before the name).
pub const DIR_ENTRY_HEADER_SIZE: usize = 8;

pub fn write_dir_entry(
    w: &mut impl Write,
    inode: InodeNumber,
    rec_len: u16,
    name_len: u8,
    file_type: FileType,
) -> io::Result<()> {
    w.write_all(&inode.to_le_bytes())?;
    w.write_all(&rec_len.to_le_bytes())?;
    w.write_all(&[name_len])?;
    w.write_all(&[file_type as u8])?;
    Ok(())
}

// ---- Parsing (read-side) ----

/// Helper: read a little-endian u16 from a byte slice at the given offset.
pub(super) fn le_u16(buf: &[u8], off: usize) -> u16 {
    u16::from_le_bytes([buf[off], buf[off + 1]])
}

/// Helper: read a little-endian u32 from a byte slice at the given offset.
fn le_u32(buf: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]])
}

impl SuperBlock {
    /// Parse a SuperBlock from a 1024-byte slice. Only reads fields the reader needs.
    pub fn read_from(buf: &[u8]) -> io::Result<Self> {
        if buf.len() < 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "superblock too short",
            ));
        }
        let magic = le_u16(buf, 56);
        if magic != SUPER_BLOCK_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("bad superblock magic: 0x{magic:04x}"),
            ));
        }
        let mut uuid = [0u8; 16];
        uuid.copy_from_slice(&buf[104..120]);
        let mut journal_uuid = [0u8; 16];
        journal_uuid.copy_from_slice(&buf[208..224]);
        let mut hash_seed = [0u32; 4];
        for (i, slot) in hash_seed.iter_mut().enumerate() {
            *slot = le_u32(buf, 236 + i * 4);
        }
        let mut journal_blocks = [0u32; 17];
        for (i, slot) in journal_blocks.iter_mut().enumerate() {
            *slot = le_u32(buf, 268 + i * 4);
        }
        Ok(SuperBlock {
            inodes_count: le_u32(buf, 0),
            blocks_count_low: le_u32(buf, 4),
            r_blocks_count_low: le_u32(buf, 8),
            free_blocks_count_low: le_u32(buf, 12),
            free_inodes_count: le_u32(buf, 16),
            first_data_block: le_u32(buf, 20),
            log_block_size: le_u32(buf, 24),
            log_cluster_size: le_u32(buf, 28),
            blocks_per_group: le_u32(buf, 32),
            clusters_per_group: le_u32(buf, 36),
            inodes_per_group: le_u32(buf, 40),
            magic,
            revision_level: le_u32(buf, 76),
            first_inode: le_u32(buf, 84),
            inode_size: le_u16(buf, 88),
            feature_compat: CompatFeature::from_bits_truncate(le_u32(buf, 92)),
            feature_incompat: IncompatFeature::from_bits_truncate(le_u32(buf, 96)),
            feature_ro_compat: RoCompatFeature::from_bits_truncate(le_u32(buf, 100)),
            uuid,
            reserved_gdt_blocks: le_u16(buf, 206),
            journal_uuid,
            journal_inum: le_u32(buf, 224),
            journal_dev: le_u32(buf, 228),
            hash_seed,
            desc_size: le_u16(buf, 254),
            journal_blocks,
            blocks_count_high: le_u32(buf, 336),
            r_blocks_count_high: le_u32(buf, 340),
            free_blocks_count_high: le_u32(buf, 344),
            log_groups_per_flex: buf[372],
            lpf_inode: le_u32(buf, 616),
            ..Default::default()
        })
    }

    /// Calculate the filesystem block size in bytes.
    pub fn block_size(&self) -> u64 {
        1024u64 << self.log_block_size
    }

    /// Calculate total block count (combining low and high 32-bit parts).
    pub fn total_blocks(&self) -> u64 {
        u64::from(self.blocks_count_low) | (u64::from(self.blocks_count_high) << 32)
    }

    /// Calculate free block count (combining low and high 32-bit parts).
    pub fn free_blocks(&self) -> u64 {
        u64::from(self.free_blocks_count_low) | (u64::from(self.free_blocks_count_high) << 32)
    }

    /// Calculate used blocks.
    pub fn used_blocks(&self) -> u64 {
        self.total_blocks().saturating_sub(self.free_blocks())
    }

    /// Calculate filesystem used bytes from superblock counters.
    ///
    /// Returns the number of bytes used by the filesystem, computed as:
    /// `(total_blocks - free_blocks) * block_size`
    ///
    /// This matches what `dumpe2fs` reports as block-level usage.
    pub fn used_bytes(&self) -> u64 {
        self.used_blocks() * self.block_size()
    }
}

impl GroupDescriptor {
    /// Parse a GroupDescriptor from a 32-byte slice.
    pub fn read_from(buf: &[u8]) -> io::Result<Self> {
        if buf.len() < GROUP_DESCRIPTOR_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "group descriptor too short",
            ));
        }
        Ok(GroupDescriptor {
            block_bitmap_low: le_u32(buf, 0),
            inode_bitmap_low: le_u32(buf, 4),
            inode_table_low: le_u32(buf, 8),
            free_blocks_count_low: le_u16(buf, 12),
            free_inodes_count_low: le_u16(buf, 14),
            used_dirs_count_low: le_u16(buf, 16),
            flags: le_u16(buf, 18),
            exclude_bitmap_low: le_u32(buf, 20),
            block_bitmap_csum_low: le_u16(buf, 24),
            inode_bitmap_csum_low: le_u16(buf, 26),
            itable_unused_low: le_u16(buf, 28),
            checksum: le_u16(buf, 30),
        })
    }
}

/// Parsed on-disk inode with combined high/low fields.
#[derive(Debug)]
pub struct ParsedInode {
    pub mode: u16,
    pub uid: u32,
    pub gid: u32,
    pub size: u64,
    pub atime: u64,
    pub ctime: u64,
    pub mtime: u64,
    pub crtime: u64,
    pub links_count: u16,
    pub blocks_low: u32,
    pub flags: InodeFlags,
    pub block: [u8; INODE_DATA_SIZE],
    pub xattr_block_low: u32,
    pub extra_isize: u16,
    pub xattr_inline: [u8; INODE_EXTRA_SIZE],
}

impl ParsedInode {
    /// Parse a 256-byte on-disk inode.
    pub fn read_from(buf: &[u8]) -> io::Result<Self> {
        if buf.len() < INODE_SIZE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "inode too short",
            ));
        }

        let mode = le_u16(buf, 0);
        let uid_low = u32::from(le_u16(buf, 2));
        let size_low = u64::from(le_u32(buf, 4));
        let atime_low = u64::from(le_u32(buf, 8));
        let ctime_low = u64::from(le_u32(buf, 12));
        let mtime_low = u64::from(le_u32(buf, 16));
        // offset 20: dtime
        let gid_low = u32::from(le_u16(buf, 24));
        let links_count = le_u16(buf, 26);
        let blocks_low = le_u32(buf, 28);
        let flags = InodeFlags::from_bits_truncate(le_u32(buf, 32));
        // offset 36: version
        // offset 40..100: block[60]
        let mut block = [0u8; INODE_DATA_SIZE];
        block.copy_from_slice(&buf[40..100]);
        // offset 100: generation
        let xattr_block_low = le_u32(buf, 104);
        let size_high = u64::from(le_u32(buf, 108));
        // offset 112: obsolete_fragment_addr
        // offset 116: blocks_high (2)
        // offset 118: xattr_block_high (2)
        let uid_high = u32::from(le_u16(buf, 120));
        let gid_high = u32::from(le_u16(buf, 122));
        // offset 124: checksum_low (2)
        // offset 126: reserved (2)
        let extra_isize = le_u16(buf, 128);
        // offset 130: checksum_high (2)
        let ctime_extra = u64::from(le_u32(buf, 132));
        let mtime_extra = u64::from(le_u32(buf, 136));
        let atime_extra = u64::from(le_u32(buf, 140));
        let crtime_low = u64::from(le_u32(buf, 144));
        let crtime_extra = u64::from(le_u32(buf, 148));
        // That's INODE_USED_SIZE = 152 bytes.

        // Extra inode space (after used size) contains inline xattrs.
        let mut xattr_inline = [0u8; INODE_EXTRA_SIZE];
        xattr_inline.copy_from_slice(&buf[INODE_USED_SIZE..INODE_SIZE]);

        Ok(ParsedInode {
            mode,
            uid: uid_low | (uid_high << 16),
            gid: gid_low | (gid_high << 16),
            size: size_low | (size_high << 32),
            atime: atime_low | (atime_extra << 32),
            ctime: ctime_low | (ctime_extra << 32),
            mtime: mtime_low | (mtime_extra << 32),
            crtime: crtime_low | (crtime_extra << 32),
            links_count,
            blocks_low,
            flags,
            block,
            xattr_block_low,
            extra_isize,
            xattr_inline,
        })
    }

    /// True if this inode has no data (mode == 0 means unused slot).
    pub fn is_empty(&self) -> bool {
        self.mode == 0 && self.links_count == 0
    }

    /// File type from mode bits.
    pub fn file_type_bits(&self) -> u16 {
        self.mode & TYPE_MASK
    }
}

/// Parsed extent tree header (12 bytes).
#[derive(Debug)]
pub struct ExtentHeader {
    pub magic: u16,
    pub entries: u16,
    pub max: u16,
    pub depth: u16,
}

impl ExtentHeader {
    pub fn read_from(buf: &[u8]) -> Self {
        ExtentHeader {
            magic: le_u16(buf, 0),
            entries: le_u16(buf, 2),
            max: le_u16(buf, 4),
            depth: le_u16(buf, 6),
        }
    }
}

/// Parsed extent leaf node (12 bytes) — maps logical block range to physical blocks.
#[derive(Debug)]
pub struct ExtentLeaf {
    pub block: u32, // logical block offset
    pub length: u16,
    pub start: u64, // physical block (low + high combined)
}

impl ExtentLeaf {
    pub fn read_from(buf: &[u8]) -> Self {
        let start_high = u64::from(le_u16(buf, 6));
        let start_low = u64::from(le_u32(buf, 8));
        ExtentLeaf {
            block: le_u32(buf, 0),
            length: le_u16(buf, 4),
            start: start_low | (start_high << 32),
        }
    }
}

/// Parsed extent index node (12 bytes) — points to next level of extent tree.
#[derive(Debug)]
pub struct ExtentIndex {
    pub block: u32, // logical block covered by this subtree
    pub leaf: u64,  // physical block of next-level node (low + high combined)
}

impl ExtentIndex {
    pub fn read_from(buf: &[u8]) -> Self {
        let leaf_low = u64::from(le_u32(buf, 4));
        let leaf_high = u64::from(le_u16(buf, 8));
        ExtentIndex {
            block: le_u32(buf, 0),
            leaf: leaf_low | (leaf_high << 32),
        }
    }
}

/// Parsed directory entry.
#[derive(Debug)]
pub struct DirEntry {
    pub inode: InodeNumber,
    pub rec_len: u16,
    pub name_len: u8,
    pub file_type: FileType,
    pub name: String,
}

impl DirEntry {
    /// Parse a directory entry from a buffer.
    ///
    /// Returns `Ok(None)` for empty/padding entries (inode 0 or name_len 0)
    /// and for a buffer too short to hold the entry. Returns `Err` when a
    /// real entry carries a name that is not valid UTF-8: ext4 permits
    /// arbitrary bytes in filenames, but `DirEntry::name` is a `String`, so
    /// rather than silently dropping the entry (which would make the file
    /// vanish from the listing) we surface the corruption to the caller.
    pub fn read_from(buf: &[u8]) -> io::Result<Option<Self>> {
        if buf.len() < DIR_ENTRY_HEADER_SIZE {
            return Ok(None);
        }
        let inode = le_u32(buf, 0);
        let rec_len = le_u16(buf, 4);
        let name_len = buf[6];
        let file_type_raw = buf[7];

        // Empty entry (inode 0 or name_len 0 = padding)
        if inode == 0 || name_len == 0 {
            return Ok(None);
        }

        let end = DIR_ENTRY_HEADER_SIZE + name_len as usize;
        if buf.len() < end {
            return Ok(None);
        }

        let name = String::from_utf8(buf[DIR_ENTRY_HEADER_SIZE..end].to_vec()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("directory entry for inode {inode} has a non-UTF-8 name"),
            )
        })?;
        let file_type = match file_type_raw {
            1 => FileType::Regular,
            2 => FileType::Directory,
            3 => FileType::Character,
            4 => FileType::Block,
            5 => FileType::Fifo,
            6 => FileType::Socket,
            7 => FileType::SymbolicLink,
            _ => FileType::Unknown,
        };

        Ok(Some(DirEntry {
            inode,
            rec_len,
            name_len,
            file_type,
            name,
        }))
    }
}

// ---- XAttr constants ----

pub const XATTR_HEADER_MAGIC: u32 = 0xea020000;

// ---- Shared constants (used by both writer and reader) ----

pub const BLOCK_SIZE: u64 = 4096;
pub const SMALL_SYMLINK_SIZE: usize = 59;
pub const INODE_FIRST: u32 = 11;
pub const INODE_JOURNAL: u32 = 8;

// ---- JBD2 (ext4 journal) constants ----

pub const JBD2_MAGIC: u32 = 0xC03B3998;
pub const JBD2_SUPERBLOCK_V2: u32 = 4;
pub const XATTR_INODE_OVERHEAD: usize = 4 + 4; // magic + empty next entry
pub const XATTR_BLOCK_OVERHEAD: usize = 32 + 4; // header + empty next entry
pub const INLINE_DATA_XATTR_OVERHEAD: usize = XATTR_INODE_OVERHEAD + 16 + 4; // entry + "data"
pub const INLINE_DATA_SIZE: usize = INODE_DATA_SIZE + INODE_EXTRA_SIZE - INLINE_DATA_XATTR_OVERHEAD;

// ---- XAttr name compression ----

struct XattrPrefix {
    index: u8,
    prefix: &'static str,
}

const XATTR_PREFIXES: &[XattrPrefix] = &[
    XattrPrefix {
        index: 2,
        prefix: "system.posix_acl_access",
    },
    XattrPrefix {
        index: 3,
        prefix: "system.posix_acl_default",
    },
    XattrPrefix {
        index: 8,
        prefix: "system.richacl",
    },
    XattrPrefix {
        index: 7,
        prefix: "system.",
    },
    XattrPrefix {
        index: 1,
        prefix: "user.",
    },
    XattrPrefix {
        index: 4,
        prefix: "trusted.",
    },
    XattrPrefix {
        index: 6,
        prefix: "security.",
    },
];

pub fn compress_xattr_name(name: &str) -> (u8, &str) {
    for p in XATTR_PREFIXES {
        if let Some(rest) = name.strip_prefix(p.prefix) {
            return (p.index, rest);
        }
    }
    (0, name)
}

pub fn decompress_xattr_name(index: u8, name: &str) -> String {
    for p in XATTR_PREFIXES {
        if index == p.index {
            return format!("{}{}", p.prefix, name);
        }
    }
    name.to_string()
}

/// Parse xattr entries from a buffer (inline inode space or block xattr area).
///
/// `offset_delta` is 0 for inline xattrs, 32 for block xattrs (accounts for the block header).
pub fn get_xattrs(buf: &[u8], xattrs: &mut BTreeMap<String, Vec<u8>>, offset_delta: u16) {
    let mut pos = 0usize;
    while pos < buf.len() {
        // Need at least 16 bytes for the entry header.
        if pos + 16 > buf.len() {
            break;
        }
        let name_len = buf[pos] as usize;
        if name_len == 0 {
            break;
        }
        let index = buf[pos + 1];
        let raw_offset = u16::from_le_bytes([buf[pos + 2], buf[pos + 3]]);
        let Some(offset) = raw_offset.checked_sub(offset_delta) else {
            break;
        };
        let value_len =
            u32::from_le_bytes([buf[pos + 8], buf[pos + 9], buf[pos + 10], buf[pos + 11]]) as usize;
        // Validate name and value bounds before accessing.
        if pos + 16 + name_len > buf.len() {
            break;
        }
        let offset_usize = offset as usize;
        if offset_usize.saturating_add(value_len) > buf.len() {
            break;
        }
        let Ok(name) = std::str::from_utf8(&buf[pos + 16..pos + 16 + name_len]) else {
            pos += ((name_len + 3) & !3usize) + 16;
            continue;
        };
        let full_name = decompress_xattr_name(index, name);
        let value = buf[offset_usize..offset_usize + value_len].to_vec();
        xattrs.insert(full_name, value);
        let entry_len = ((name_len + 3) & !3usize) + 16;
        pos += entry_len;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Create a minimal valid superblock buffer for testing.
    fn make_test_superblock(
        blocks_count_low: u32,
        blocks_count_high: u32,
        free_blocks_count_low: u32,
        free_blocks_count_high: u32,
        log_block_size: u32,
    ) -> [u8; 1024] {
        let mut buf = [0u8; 1024];
        // blocks_count_low at offset 4
        buf[4..8].copy_from_slice(&blocks_count_low.to_le_bytes());
        // free_blocks_count_low at offset 12
        buf[12..16].copy_from_slice(&free_blocks_count_low.to_le_bytes());
        // log_block_size at offset 24
        buf[24..28].copy_from_slice(&log_block_size.to_le_bytes());
        // magic at offset 56
        buf[56..58].copy_from_slice(&SUPER_BLOCK_MAGIC.to_le_bytes());
        // blocks_count_high at offset 336
        buf[336..340].copy_from_slice(&blocks_count_high.to_le_bytes());
        // free_blocks_count_high at offset 344
        buf[344..348].copy_from_slice(&free_blocks_count_high.to_le_bytes());
        buf
    }

    #[test]
    fn test_superblock_block_size() {
        // log_block_size = 0 means 1024 << 0 = 1024 bytes
        let buf = make_test_superblock(1000, 0, 500, 0, 0);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.block_size(), 1024);

        // log_block_size = 2 means 1024 << 2 = 4096 bytes
        let buf = make_test_superblock(1000, 0, 500, 0, 2);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.block_size(), 4096);
    }

    #[test]
    fn test_superblock_total_blocks_32bit() {
        let buf = make_test_superblock(1_000_000, 0, 500_000, 0, 0);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.total_blocks(), 1_000_000);
    }

    #[test]
    fn test_superblock_total_blocks_64bit() {
        // Test with high bits set (large filesystem)
        let buf = make_test_superblock(0, 1, 0, 0, 0);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.total_blocks(), 1u64 << 32);

        // Combined: low = 100, high = 2 => 2 * 2^32 + 100
        let buf = make_test_superblock(100, 2, 0, 0, 0);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.total_blocks(), (2u64 << 32) + 100);
    }

    #[test]
    fn test_superblock_free_blocks_64bit() {
        // Test with high bits set
        let buf = make_test_superblock(0, 0, 500, 1, 0);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.free_blocks(), (1u64 << 32) + 500);
    }

    #[test]
    fn test_superblock_used_blocks() {
        let buf = make_test_superblock(1_000_000, 0, 400_000, 0, 0);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.used_blocks(), 600_000);
    }

    #[test]
    fn test_superblock_used_bytes() {
        // 1000 total blocks, 400 free, 600 used, 4096 byte blocks
        // used_bytes = 600 * 4096 = 2,457,600
        let buf = make_test_superblock(1000, 0, 400, 0, 2);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.used_bytes(), 600 * 4096);
    }

    #[test]
    fn test_superblock_used_bytes_large_fs() {
        // Simulate a ~4TB filesystem with 4KB blocks
        // total = 1 billion blocks, free = 200 million, used = 800 million
        // This fits in 32-bit, but tests the calculation at scale
        let buf = make_test_superblock(1_000_000_000, 0, 200_000_000, 0, 2);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.used_blocks(), 800_000_000);
        assert_eq!(sb.used_bytes(), 800_000_000u64 * 4096);
    }

    #[test]
    fn test_superblock_used_bytes_saturating() {
        // Edge case: free > total (shouldn't happen, but test saturating_sub)
        let buf = make_test_superblock(100, 0, 200, 0, 0);
        let sb = SuperBlock::read_from(&buf).unwrap();
        assert_eq!(sb.used_blocks(), 0); // saturating_sub prevents underflow
    }

    /// Build a raw on-disk directory entry: 8-byte header + name bytes.
    fn make_dir_entry(inode: u32, file_type: u8, name: &[u8]) -> Vec<u8> {
        let rec_len = (DIR_ENTRY_HEADER_SIZE + name.len()) as u16;
        let mut buf = Vec::with_capacity(rec_len as usize);
        buf.extend_from_slice(&inode.to_le_bytes());
        buf.extend_from_slice(&rec_len.to_le_bytes());
        buf.push(name.len() as u8);
        buf.push(file_type);
        buf.extend_from_slice(name);
        buf
    }

    #[test]
    fn test_dir_entry_valid_utf8_name() {
        let buf = make_dir_entry(12, 1, b"hello.txt");
        let entry = DirEntry::read_from(&buf).unwrap().expect("real entry");
        assert_eq!(entry.inode, 12);
        assert_eq!(entry.name, "hello.txt");
    }

    #[test]
    fn test_dir_entry_padding_returns_none() {
        // inode 0 = padding/empty slot, not an error.
        let buf = make_dir_entry(0, 0, b"ignored");
        assert!(DirEntry::read_from(&buf).unwrap().is_none());
    }

    #[test]
    fn test_dir_entry_non_utf8_name_surfaces_error() {
        // A real entry (inode != 0) whose name is not valid UTF-8 must NOT be
        // silently dropped — that would make the file vanish from the listing.
        // 0xFF, 0xFE are invalid UTF-8 lead bytes.
        let buf = make_dir_entry(7, 1, &[b'a', 0xFF, 0xFE, b'b']);
        let err = DirEntry::read_from(&buf).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }
}
