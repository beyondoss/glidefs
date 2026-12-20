//! mintcheck: the performer-type checks of scripts/gates/gate-sites.py, over a real Rust AST (verus_syn parses `verus! { .. }` bodies too), so no
//! formatting, attribute order, helper call shape or file layout can hide a mint from it.
//!
//!   mintcheck --perf=A,B --exempt=A::f,mod::g --sealed=Trait:HomeType:home/file.rs --verdict=T:V1,V2  <flags>:<path> ...
//!
//! Each file argument is `<flags>:<path>`; flags M (the file defines performer types: check its pub fns that return one), T (check its trait impls and
//! derives, test code skipped) and S (check only the sealed-trait impls; tests included). Every file named is parsed into one pool: a call inside a
//! mint fn resolves to a fn of that pool (`mk()`, `Self::mk()`, `Ty::mk()`, `module::mk()`, `self.mk()`), through any chain, across files of one crate.
//!
//! Output, one finding per line (the gate prints them as they are): MINT-NO-OBSERVATION, MINT-ECHO, MINT-TRAIT, SEALED-IMPL. Exit 0 always; a file
//! that does not parse is a finding too (PARSE), never a skip.
use quote::ToTokens;
use std::collections::{BTreeSet, HashSet};
use verus_syn::visit::{self, Visit};
use verus_syn::*;

const CONSTRUCTIVE_OK: &[&str] = &["Debug", "Display", "Drop", "PartialEq", "Eq", "Hash", "PartialOrd", "Ord", "Serialize", "Error", "Send", "Sync"];

struct F {
    file: String,
    name: String,
    impl_ty: Option<String>,
    is_pub: bool,
    has_self: bool,
    params: Vec<(String, String)>,
    ret: Option<Type>,
    body: Block,
    mutant_only: bool,
}

fn last_ident(p: &Path) -> String { p.segments.last().map(|s| s.ident.to_string()).unwrap_or_default() }
fn ty_ident(t: &Type) -> String {
    match t {
        Type::Path(p) => last_ident(&p.path),
        Type::Reference(r) => ty_ident(&r.elem),
        Type::Paren(p) => ty_ident(&p.elem),
        Type::Group(g) => ty_ident(&g.elem),
        Type::TraitObject(o) => o.bounds.iter().find_map(|b| if let TypeParamBound::Trait(t) = b { Some(last_ident(&t.path)) } else { None }).unwrap_or_default(),
        _ => String::new(),
    }
}
fn idents_of(ts: proc_macro2::TokenStream, out: &mut HashSet<String>) {
    for t in ts {
        match t {
            proc_macro2::TokenTree::Ident(i) => { out.insert(i.to_string()); }
            proc_macro2::TokenTree::Group(g) => idents_of(g.stream(), out),
            _ => {}
        }
    }
}
fn type_mentions(t: &Type, name: &str) -> bool { let mut s = HashSet::new(); idents_of(t.to_token_stream(), &mut s); s.contains(name) }
fn attr_is_cfg_test(a: &Attribute) -> bool { a.path().is_ident("cfg") && { let mut s = HashSet::new(); idents_of(a.meta.to_token_stream(), &mut s); s.contains("test") } }
/// Exactly `feature = "mut_..."`: a seeded mutant's own switch. `any(unix, feature = "mut_x")`, `not(feature = "mut_x")` and `all(..)` are production code too.
fn is_mut_feature(m: &Meta) -> bool {
    matches!(m, Meta::NameValue(nv) if nv.path.is_ident("feature") && matches!(&nv.value, Expr::Lit(ExprLit { lit: Lit::Str(s), .. }) if s.value().starts_with("mut_")))
}
fn mutant_cfg(a: &Attribute) -> bool {
    a.path().is_ident("cfg") && matches!(&a.meta, Meta::List(l) if l.parse_args::<Meta>().map_or(false, |m| is_mut_feature(&m)))
}
fn is_cfg_test(attrs: &[Attribute]) -> bool { attrs.iter().any(attr_is_cfg_test) }
fn line(sp: proc_macro2::Span) -> usize { sp.start().line }
fn stem(f: &str) -> String { f.rsplit('/').next().unwrap_or(f).trim_end_matches(".rs").to_string() }
fn crate_of(f: &str) -> String { f.split("/src/").next().unwrap_or(f).to_string() }

/// This verus_syn predates Verus's `x !is V`; for the gate's purposes (specs are not read) the `!` is dropped so the block parses.
fn fix_not_is(ts: proc_macro2::TokenStream) -> proc_macro2::TokenStream {
    use proc_macro2::{Group, TokenTree};
    let v: Vec<TokenTree> = ts.into_iter().collect();
    let mut out = vec![];
    for (i, t) in v.iter().enumerate() {
        match t {
            TokenTree::Punct(p) if p.as_char() == '!' && matches!(v.get(i + 1), Some(TokenTree::Ident(n)) if n == "is") => {}
            TokenTree::Group(g) => { let mut ng = Group::new(g.delimiter(), fix_not_is(g.stream())); ng.set_span(g.span()); out.push(TokenTree::Group(ng)) }
            other => out.push(other.clone()),
        }
    }
    out.into_iter().collect()
}

fn item_attrs(it: &Item) -> &[Attribute] {
    match it {
        Item::Fn(i) => &i.attrs, Item::Impl(i) => &i.attrs, Item::Mod(i) => &i.attrs, Item::Struct(i) => &i.attrs, Item::Enum(i) => &i.attrs,
        Item::Macro(i) => &i.attrs, Item::Trait(i) => &i.attrs, Item::Const(i) => &i.attrs, Item::Static(i) => &i.attrs, Item::Type(i) => &i.attrs,
        Item::Use(i) => &i.attrs, Item::Union(i) => &i.attrs, _ => &[],
    }
}
/// Every item at ANY depth: through `mod { }`, `verus! { }`, and fn bodies and blocks (an `impl Default for Tok` inside a fn body is an impl like any
/// other). `skip_test` drops `#[cfg(test)]` items and methods.
struct Collect<'a> { skip_cfg: bool, skip_test: bool, out: &'a mut Vec<Item>, errs: &'a mut Vec<String>, file: &'a str }
impl<'a, 'ast> Visit<'ast> for Collect<'a> {
    fn visit_item(&mut self, it: &'ast Item) {
        if self.skip_test && is_cfg_test(item_attrs(it)) { return; }
        if self.skip_cfg && item_attrs(it).iter().any(|a| a.path().is_ident("cfg") || a.path().is_ident("cfg_attr")) { return; }   // a cfg'd item, and everything under it, may never compile
        if let Item::Macro(m) = it {
            if m.mac.path.is_ident("verus") || m.mac.path.is_ident("verus_") {
                match parse2::<File>(fix_not_is(m.mac.tokens.clone())) {
                    Ok(g) => for x in &g.items { self.visit_item(x); },
                    Err(e) => self.errs.push(format!("PARSE {}:{}: the verus! block does not parse ({e}); the gate cannot read it", self.file, e.span().start().line)),
                }
                return;
            }
        }
        self.out.push(it.clone());
        visit::visit_item(self, it);
    }
    fn visit_impl_item_fn(&mut self, f: &'ast ImplItemFn) {
        if self.skip_test && is_cfg_test(&f.attrs) { return; }
        visit::visit_impl_item_fn(self, f);
    }
}
fn flat(items: &[Item], skip_test: bool, out: &mut Vec<Item>, errs: &mut Vec<String>, file: &str) { flat_cfg(items, skip_test, false, out, errs, file) }
fn flat_cfg(items: &[Item], skip_test: bool, skip_cfg: bool, out: &mut Vec<Item>, errs: &mut Vec<String>, file: &str) {
    let mut c = Collect { skip_cfg, skip_test, out, errs, file };
    for it in items { c.visit_item(it); }
}

fn fn_of(file: &str, impl_ty: Option<String>, vis_pub: bool, attrs: &[Attribute], sig: &Signature, block: &Block) -> Option<F> {
    if matches!(sig.mode, FnMode::Spec(_) | FnMode::SpecChecked(_) | FnMode::Proof(_) | FnMode::ProofAxiom(_)) { return None; }
    let mut params = vec![]; let mut has_self = false;
    for a in &sig.inputs {
        match &a.kind {
            FnArgKind::Receiver(_) => has_self = true,
            FnArgKind::Typed(pt) => params.push((match &*pt.pat { Pat::Ident(i) => i.ident.to_string(), _ => String::new() }, pt.ty.to_token_stream().to_string())),
        }
    }
    let ret = match &sig.output { ReturnType::Type(_, _, _, t) => Some((**t).clone()), _ => None };
    Some(F { file: file.into(), name: sig.ident.to_string(), impl_ty, is_pub: vis_pub, has_self, params, ret, body: block.clone(), mutant_only: attrs.iter().any(mutant_cfg) })
}
fn is_pub(v: &Visibility) -> bool { !matches!(v, Visibility::Inherited) }

struct Pool { fns: Vec<F> }
impl Pool {
    fn returns(&self, f: &F, t: &str) -> bool {
        match &f.ret { Some(r) => type_mentions(r, t) || (f.impl_ty.as_deref() == Some(t) && type_mentions(r, "Self")), None => false }
    }
    /// The fns a call expression can mean. `cur` is the fn the call is in. `method`: 0 a path call, 1 a method on `self`, 2 a method on another receiver.
    fn resolve(&self, cur: &F, path: &[String], method: u8) -> Vec<usize> {
        let name = match path.last() { Some(n) => n, None => return vec![] };
        let same_crate = |g: &F| crate_of(&g.file) == crate_of(&cur.file);
        let idx = |pred: &dyn Fn(&F) -> bool| -> Vec<usize> { self.fns.iter().enumerate().filter(|(_, g)| g.name == *name && same_crate(g) && pred(g)).map(|(i, _)| i).collect() };
        if method == 1 { return idx(&|g| g.has_self && g.impl_ty == cur.impl_ty); }
        if method == 2 { return idx(&|g| g.has_self); }
        if path.len() == 1 {
            let same = idx(&|g| g.impl_ty.is_none() && g.file == cur.file);
            return if same.is_empty() { idx(&|g| g.impl_ty.is_none()) } else { same };
        }
        let q = &path[path.len() - 2];
        if q == "Self" { return idx(&|g| g.impl_ty == cur.impl_ty && cur.impl_ty.is_some()); }
        let typed = idx(&|g| g.impl_ty.as_deref() == Some(q.as_str()));
        if !typed.is_empty() { return typed; }
        let modded = idx(&|g| g.impl_ty.is_none() && stem(&g.file) == *q);
        if !modded.is_empty() { modded } else { idx(&|g| g.impl_ty.is_none()) }
    }
}

#[derive(Default, Clone)]
struct Sum { branch: bool, leaves: Vec<String> }

struct Walk<'a> { pool: &'a Pool, cur: &'a F, t: &'a str, depth: usize, seen: &'a mut Vec<usize>, sum: Sum, in_leaf: bool }
/// `cfg!(feature = "mut_..")` exactly: a seeded mutant's arm. Any other `cfg!(..)` is a real branch of the fn.
fn is_cfg_macro(e: &Expr) -> bool { matches!(e, Expr::Macro(m) if m.mac.path.is_ident("cfg") && parse2::<Meta>(m.mac.tokens.clone()).map_or(false, |x| is_mut_feature(&x))) }
impl<'a> Walk<'a> {
    fn call(&mut self, path: Vec<String>, method: u8, args: &str) {
        if self.depth >= 8 { return; }
        for i in self.pool.resolve(self.cur, &path, method) {
            let g = &self.pool.fns[i];
            let ret_t = self.pool.returns(g, self.t);
            // a helper that returns the type is part of the mint; any other callee counts only when its value flows into a construction (a decision fn
            // feeding a field: `Tok { mode: pick(x) }`), never a branch whose result is dropped
            if self.seen.contains(&i) || !(ret_t || self.in_leaf) { continue; }
            self.seen.push(i);
            let mut w = Walk { pool: self.pool, cur: g, t: self.t, depth: self.depth + 1, seen: self.seen, sum: Sum::default(), in_leaf: self.in_leaf && !ret_t };
            w.visit_block(&g.body);
            let s = w.sum;
            self.seen.pop();
            self.sum.branch |= s.branch;
            if ret_t { for l in s.leaves { self.sum.leaves.push(format!("{}#{}", args, l)); } }
        }
    }
}
impl<'a, 'ast> Visit<'ast> for Walk<'a> {
    fn visit_expr_if(&mut self, e: &'ast ExprIf) {
        if is_cfg_macro(&e.cond) { // a seeded mutant's arm is not the fn's logic: only the else side is production
            if let Some((_, el)) = &e.else_branch { self.visit_expr(el); }
            return;
        }
        self.sum.branch = true; visit::visit_expr_if(self, e);
    }
    fn visit_expr_match(&mut self, e: &'ast ExprMatch) { self.sum.branch = true; visit::visit_expr_match(self, e); }
    fn visit_expr_try(&mut self, e: &'ast ExprTry) { self.sum.branch = true; visit::visit_expr_try(self, e); }
    fn visit_expr_while(&mut self, e: &'ast ExprWhile) { self.sum.branch = true; visit::visit_expr_while(self, e); }
    fn visit_expr_for_loop(&mut self, e: &'ast ExprForLoop) { self.sum.branch = true; visit::visit_expr_for_loop(self, e); }
    fn visit_expr_loop(&mut self, e: &'ast ExprLoop) { self.sum.branch = true; visit::visit_expr_loop(self, e); }
    fn visit_expr_struct(&mut self, e: &'ast ExprStruct) {
        let n = last_ident(&e.path);
        if n == self.t || (n == "Self" && self.cur.impl_ty.as_deref() == Some(self.t)) {
            self.sum.leaves.push(e.to_token_stream().to_string());
            let was = std::mem::replace(&mut self.in_leaf, true); visit::visit_expr_struct(self, e); self.in_leaf = was; return;
        }
        visit::visit_expr_struct(self, e);
    }
    fn visit_expr_call(&mut self, e: &'ast ExprCall) {
        if let Expr::Path(p) = &*e.func {
            let segs: Vec<String> = p.path.segments.iter().map(|s| s.ident.to_string()).collect();
            let n = segs.last().cloned().unwrap_or_default();
            let args = e.args.to_token_stream().to_string();
            if segs.len() == 1 && (n == self.t || (n == "Self" && self.cur.impl_ty.as_deref() == Some(self.t))) {
                self.sum.leaves.push(e.to_token_stream().to_string());
                let was = std::mem::replace(&mut self.in_leaf, true); visit::visit_expr_call(self, e); self.in_leaf = was; return;
            }
            self.call(segs, 0, &args);
        }
        visit::visit_expr_call(self, e);
    }
    fn visit_expr_method_call(&mut self, e: &'ast ExprMethodCall) {
        if e.method == "then" || e.method == "then_some" { self.sum.branch = true; }
        let on_self = matches!(&*e.receiver, Expr::Path(p) if p.path.is_ident("self"));
        self.call(vec![e.method.to_string()], if on_self { 1 } else { 2 }, &e.args.to_token_stream().to_string());
        visit::visit_expr_method_call(self, e);
    }
}

fn bool_only(e: &Expr, bools: &HashSet<String>) -> bool {
    match e {
        Expr::Path(p) => p.path.get_ident().map_or(false, |i| bools.contains(&i.to_string())),
        Expr::Lit(l) => matches!(l.lit, Lit::Bool(_)),
        Expr::Paren(p) => bool_only(&p.expr, bools),
        Expr::Group(g) => bool_only(&g.expr, bools),
        Expr::Unary(u) => matches!(u.op, UnOp::Not(_)) && bool_only(&u.expr, bools),
        Expr::Binary(b) => matches!(b.op, BinOp::And(_) | BinOp::Or(_)) && bool_only(&b.left, bools) && bool_only(&b.right, bools),
        _ => false,
    }
}
/// The fn's whole answer is decided by its own bool parameters (`if has && !hot { Some(T) } else { None }`, a `match` on them, `.then(..)`, a helper
/// that is itself one): the "decision" is the caller's own fact.
fn bool_echo(pool: &Pool, f: &F, depth: usize) -> bool {
    let mut bools: HashSet<String> = f.params.iter().filter(|(_, t)| t.trim() == "bool").map(|(n, _)| n.clone()).collect();
    if bools.is_empty() && depth == 0 { return false; }
    let mut stmts = f.body.stmts.iter().peekable();
    while let Some(s) = stmts.next() {
        match s {
            Stmt::Local(l) => {
                let (Pat::Ident(i), Some(init)) = (&l.pat, &l.init) else { return false };
                if !bool_only(&init.expr, &bools) { return false; }
                bools.insert(i.ident.to_string());
            }
            Stmt::Expr(e, None) if stmts.peek().is_none() => return tail_echo(pool, f, e, &bools, depth),
            _ => return false,
        }
    }
    false
}
fn tail_echo(pool: &Pool, f: &F, e: &Expr, bools: &HashSet<String>, depth: usize) -> bool {
    match e {
        Expr::If(i) => bool_only(&i.cond, bools),
        Expr::Match(m) => bool_only(&m.expr, bools),
        Expr::MethodCall(m) if m.method == "then" || m.method == "then_some" => bool_only(&m.receiver, bools),
        Expr::Block(b) if b.block.stmts.len() == 1 => matches!(&b.block.stmts[0], Stmt::Expr(x, None) if tail_echo(pool, f, x, bools, depth)),
        Expr::Paren(p) => tail_echo(pool, f, &p.expr, bools, depth),
        Expr::Call(c) if depth < 6 => {
            let Expr::Path(p) = &*c.func else { return false };
            let segs: Vec<String> = p.path.segments.iter().map(|s| s.ident.to_string()).collect();
            // every argument is the caller's own bool or a literal: the helper decides over nothing observed
            if !c.args.iter().all(|a| bool_only(a, bools) || matches!(a, Expr::Lit(_))) { return false; }
            pool.resolve(f, &segs, 0).into_iter().any(|i| {
                let g = &pool.fns[i];
                let n = g.params.iter().filter(|(_, t)| t.trim() == "bool").count();
                n > 0 && n == g.params.len() && bool_echo(pool, g, depth + 1)
            })
        }
        _ => false,
    }
}

fn pat_names(p: &Pat, out: &mut HashSet<String>) {
    struct N<'a>(&'a mut HashSet<String>);
    impl<'a, 'ast> Visit<'ast> for N<'a> { fn visit_pat_ident(&mut self, i: &'ast PatIdent) { self.0.insert(i.ident.to_string()); visit::visit_pat_ident(self, i); } }
    N(out).visit_pat(p);
}
/// The fn's first branching statement (an `if` or a `match`, after any `let` bindings) reads one of its own bool parameters itself, directly or through a
/// binding of one (`if has_map && unconfirmed == 0`, `if !has_map { return None }`, `let ok = has_map && n == 0; if ok`, `match has_map`): a bool is a fact
/// the caller asserts, not an observation. A bool handed to a call (`reapable(pack_gone, ..)`) is that fn's input and passes.
fn reads_bool_param(f: &F) -> bool {
    let mut tainted: HashSet<String> = f.params.iter().filter(|(_, t)| t.trim() == "bool").map(|(n, _)| n.clone()).collect();
    if tainted.is_empty() { return false; }
    fn reads(e: &Expr, t: &HashSet<String>) -> bool {
        struct R<'a> { t: &'a HashSet<String>, hit: bool }
        impl<'a, 'ast> Visit<'ast> for R<'a> {
            fn visit_expr_call(&mut self, _: &'ast ExprCall) {}
            fn visit_expr_method_call(&mut self, e: &'ast ExprMethodCall) { self.visit_expr(&e.receiver); }
            fn visit_expr_macro(&mut self, _: &'ast ExprMacro) {}
            fn visit_expr_path(&mut self, e: &'ast ExprPath) { if e.path.get_ident().map_or(false, |i| self.t.contains(&i.to_string())) { self.hit = true; } }
        }
        let mut r = R { t, hit: false }; r.visit_expr(e); r.hit
    }
    for st in &f.body.stmts {
        match st {
            Stmt::Local(l) => {
                let Some(init) = &l.init else { continue };
                // `let (ok, n) = (has_map, n)`: element by element when both sides are tuples of one length; any other pattern taints every name it binds
                let (mut pats, mut es): (Vec<&Pat>, Vec<&Expr>) = (vec![&l.pat], vec![&*init.expr]);
                if let (Pat::Tuple(pt), Expr::Tuple(et)) = (&l.pat, &*init.expr) { if pt.elems.len() == et.elems.len() { pats = pt.elems.iter().collect(); es = et.elems.iter().collect(); } }
                for (p, e) in pats.into_iter().zip(es) { if reads(e, &tainted) { pat_names(p, &mut tainted); } }
            }
            Stmt::Expr(Expr::If(i), _) => return !is_cfg_macro(&i.cond) && reads(&i.cond, &tainted),
            Stmt::Expr(Expr::Match(m), _) => return reads(&m.expr, &tainted),
            _ => return false,
        }
    }
    false
}
/// A param whose type names a verdict enum listed for the type and that the body branches on (`match v`, `v == X`, `if let P = v`, `matches!(v, ..)`).
fn verdict_param(f: &F, vs: Option<&HashSet<String>>) -> Option<String> {
    let vs = vs?; if f.has_self { return None; }
    for (n, ty) in &f.params {
        if n.is_empty() { continue; }
        let mut ids = HashSet::new(); idents_of(ty.parse().unwrap_or_default(), &mut ids);
        if !ids.iter().any(|i| vs.contains(i)) { continue; }
        struct B<'a> { n: &'a str, hit: bool }
        fn is_n(e: &Expr, n: &str) -> bool { match e { Expr::Path(p) => p.path.is_ident(n), Expr::Unary(u) => is_n(&u.expr, n), Expr::Reference(r) => is_n(&r.expr, n), Expr::Paren(p) => is_n(&p.expr, n), _ => false } }
        impl<'a, 'ast> Visit<'ast> for B<'a> {
            fn visit_expr_match(&mut self, e: &'ast ExprMatch) { if is_n(&e.expr, self.n) { self.hit = true; } visit::visit_expr_match(self, e); }
            fn visit_expr_binary(&mut self, e: &'ast ExprBinary) { if matches!(e.op, BinOp::Eq(_) | BinOp::Ne(_)) && (is_n(&e.left, self.n) || is_n(&e.right, self.n)) { self.hit = true; } visit::visit_expr_binary(self, e); }
            fn visit_expr_let(&mut self, e: &'ast ExprLet) { if is_n(&e.expr, self.n) { self.hit = true; } visit::visit_expr_let(self, e); }
            fn visit_expr_macro(&mut self, e: &'ast ExprMacro) {
                if e.mac.path.is_ident("matches") { if let Some(proc_macro2::TokenTree::Ident(i)) = e.mac.tokens.clone().into_iter().find(|t| !matches!(t, proc_macro2::TokenTree::Punct(_))) { if i == self.n { self.hit = true; } } }
            }
        }
        let mut b = B { n, hit: false };
        b.visit_block(&f.body);
        if b.hit { return Some(n.clone()); }
    }
    None
}

fn derives(a: &Attribute) -> Vec<String> {
    let mut out = vec![];
    let mut grab = |m: &Meta| {
        if let Meta::List(l) = m { if l.path.is_ident("derive") { let mut s = vec![]; idents_of_last(l.tokens.clone(), &mut s); out.extend(s); } }
    };
    if a.path().is_ident("cfg_attr") {
        if let Meta::List(l) = &a.meta {
            if let Ok(ms) = l.parse_args_with(punctuated::Punctuated::<Meta, Token![,]>::parse_terminated) { for m in ms.iter().skip(1) { grab(m); } }
        }
    } else { grab(&a.meta); }
    out
}
fn idents_of_last(ts: proc_macro2::TokenStream, out: &mut Vec<String>) {
    // `derive(a::B, C)`: the last segment of each comma-separated path
    let mut cur: Option<String> = None;
    for t in ts {
        match t {
            proc_macro2::TokenTree::Ident(i) => cur = Some(i.to_string()),
            proc_macro2::TokenTree::Punct(p) if p.as_char() == ',' => { if let Some(c) = cur.take() { out.push(c); } }
            _ => {}
        }
    }
    if let Some(c) = cur { out.push(c); }
}

fn main() {
    let mut perf: BTreeSet<String> = BTreeSet::new();
    let mut ex: HashSet<String> = HashSet::new();
    let mut sealed: Vec<(String, String, String)> = vec![];
    let mut verdicts: std::collections::HashMap<String, HashSet<String>> = Default::default();
    let mut files: Vec<(String, String)> = vec![];
    for a in std::env::args().skip(1) {
        if let Some(v) = a.strip_prefix("--perf=") { perf = v.split(',').filter(|x| !x.is_empty()).map(String::from).collect(); }
        else if let Some(v) = a.strip_prefix("--exempt=") { ex = v.split(',').filter(|x| !x.is_empty()).map(String::from).collect(); }
        else if let Some(v) = a.strip_prefix("--verdict=") { if let Some((t, vs)) = v.split_once(':') { verdicts.insert(t.into(), vs.split(',').filter(|x| !x.is_empty()).map(String::from).collect()); } }
        else if let Some(v) = a.strip_prefix("--sealed=") { let p: Vec<_> = v.splitn(3, ':').collect(); sealed.push((p[0].into(), p[1].into(), p[2].into())); }
        else if let Some((fl, p)) = a.split_once(':') { files.push((fl.into(), p.into())); }
    }
    let root = std::env::var("MINTCHECK_ROOT").unwrap_or_else(|_| ".".into());
    let mut out: Vec<String> = vec![];
    let mut pool = Pool { fns: vec![] };
    let mut per_file: Vec<(String, String, Vec<Item>, Vec<Item>, Vec<Item>)> = vec![]; // flags, path, all items, non-test items, items under no #[cfg] (P files only)
    for (fl, p) in &files {
        let src = match std::fs::read_to_string(format!("{root}/{p}")) { Ok(s) => s, Err(e) => { out.push(format!("PARSE {p}: unreadable ({e})")); continue } };
        let file = match parse_file(&src) { Ok(f) => f, Err(e) => { out.push(format!("PARSE {p}:{}: does not parse ({e}); the gate cannot read it", e.span().start().line)); continue } };
        let (mut all, mut live) = (vec![], vec![]);
        flat(&file.items, false, &mut all, &mut out, p);
        flat(&file.items, true, &mut live, &mut out, p);
        let mut uncfg = vec![];
        if fl.contains('P') { flat_cfg(&file.items, false, true, &mut uncfg, &mut vec![], p); }   // P reads only items no enclosing #[cfg] can switch off
        for it in &live {
            match it {
                Item::Fn(f) => if let Some(g) = fn_of(p, None, is_pub(&f.vis), &f.attrs, &f.sig, &f.block) { pool.fns.push(g) },
                Item::Impl(im) => for ii in &im.items {
                    if let ImplItem::Fn(f) = ii {
                        if is_cfg_test(&f.attrs) { continue; }
                        if let Some(g) = fn_of(p, Some(ty_ident(&im.self_ty)), is_pub(&f.vis), &f.attrs, &f.sig, &f.block) { pool.fns.push(g) }
                    }
                },
                _ => {}
            }
        }
        per_file.push((fl.clone(), p.clone(), all, live, uncfg));
    }
    let exempt = |keys: &[String]| keys.iter().any(|k| ex.contains(k));
    // MINT-NO-OBSERVATION / MINT-ECHO: the pub fns of a defining file that return a performer type
    for (i, f) in pool.fns.iter().enumerate() {
        if !per_file.iter().any(|(fl, p, _, _, _)| *p == f.file && fl.contains('M')) || !f.is_pub || f.mutant_only { continue; }
        for t in &perf {
            let nested = !pool.returns(f, t);
            let key = format!("{}{}", f.impl_ty.as_ref().map(|x| format!("{x}::")).unwrap_or_default(), f.name);
            if exempt(&[format!("{t}::{}", f.name), f.impl_ty.as_ref().map(|x| format!("{x}::{}", f.name)).unwrap_or_default(), format!("{}::{}", stem(&f.file), f.name)]) { continue; }
            if nested {
                // A performer type built INSIDE an answer of another type (`Load::Quarantine(SetAside { .. })`, `PathAct::RemoveAndBind(RemoveStale { .. })`): the pub fn that
                // builds it is the mint, whatever it returns. It must take an observation, branch, and not build one value on every branch.
                if f.has_self { continue; }
                let mut seen = vec![i];
                let mut w = Walk { pool: &pool, cur: f, t, depth: 0, seen: &mut seen, sum: Sum::default(), in_leaf: false };
                w.visit_block(&f.body);
                let s = w.sum;
                if s.leaves.is_empty() { continue; }
                let at = format!("{}: pub fn {key}", f.file);
                if f.params.is_empty() {
                    out.push(format!("MINT-NO-OBSERVATION {at} builds the performer type {t} inside its answer and takes no observation: anyone can call it for a go-ahead no decision made"));
                } else if !s.branch {
                    out.push(format!("MINT-ECHO {at} builds the performer type {t} inside its answer with no branch: the go-ahead is an echo of caller input, not the output of a decision (make it branch on a check, or delist {t})"));
                } else if s.leaves.len() >= 2 && s.leaves.iter().all(|l| *l == s.leaves[0]) {
                    out.push(format!("MINT-ECHO {at} builds the performer type {t} inside its answer and builds the same value on every branch: a branch that cannot change the answer decides nothing"));
                }
                continue;
            }
            let r = f.ret.as_ref().unwrap();
            let top = match r { Type::Path(p) => last_ident(&p.path), _ => String::new() };
            let wrapped = top == "Option" || top == "Result";
            let bare = !wrapped && !matches!(r, Type::Tuple(_));
            let mut seen = vec![i];
            let mut w = Walk { pool: &pool, cur: f, t, depth: 0, seen: &mut seen, sum: Sum::default(), in_leaf: false };
            w.visit_block(&f.body);
            let s = w.sum;
            let at = format!("{}: pub fn {key}", f.file);
            if f.params.is_empty() && !f.has_self {
                out.push(format!("MINT-NO-OBSERVATION {at} returns the performer type {t} and takes no observation: anyone can call it for a go-ahead no decision made (list it in scripts/gates/performer-mints.txt with a reason only if it is an identity, not a verdict)"));
            } else if f.has_self { continue; }
            else if bare && !s.branch {
                out.push(format!("MINT-ECHO {at} returns the performer type {t} from its arguments with no branch: the go-ahead is an echo of caller input, not the output of a decision (make it return Option/Result on a check, or delist {t})"));
            } else if wrapped && !s.branch && !s.leaves.is_empty() {
                out.push(format!("MINT-ECHO {at} returns the performer type {t} wrapped in Option/Result with no branch: the go-ahead is unconditional, an echo of the call, not a decision (make it check something it observed, or delist {t})"));
            } else if wrapped && (bool_echo(&pool, f, 0) || reads_bool_param(f)) {
                out.push(format!("MINT-ECHO {at} returns the performer type {t} wrapped in Option/Result on the caller's own bool parameter: the go-ahead is an echo of a caller fact (a config flag), not a decision over observed state (take the observation itself: a stat's Seen, a verdict enum, a count; or delist {t})"));
            } else if let Some(v) = verdict_param(f, verdicts.get(t.as_str())) {
                out.push(format!("MINT-ECHO {at} returns the performer type {t} by branching on `{v}`, a verdict enum performer-types.txt lists for {t} that the caller hands in: the licence is the caller's decision, not the kernel's (take the facts the deciding fn reads and call it here)"));
            } else if bare && s.leaves.len() >= 2 && s.leaves.iter().all(|l| *l == s.leaves[0]) {
                out.push(format!("MINT-ECHO {at} returns the performer type {t} and builds the same value on every branch: a branch that cannot change the answer decides nothing (make the branches differ on a check, or delist {t})"));
            }
        }
    }
    // MINT-TRAIT: a trait impl for / returning a performer type, a derive that copies or builds one from nothing
    for (fl, p, _all, live, _) in &per_file {
        if !fl.contains('T') { continue; }
        for it in live {
            match it {
                Item::Impl(im) => {
                    let Some((neg, tp, _)) = &im.trait_ else { continue };
                    let tr = last_ident(tp);
                    if neg.is_some() || CONSTRUCTIVE_OK.contains(&tr.as_str()) { continue; }
                    let self_ty = ty_ident(&im.self_ty);
                    for t in &perf {
                        if exempt(&[format!("{t}::{tr}"), format!("{}::{tr}", stem(p))]) { continue; }
                        let returns = im.items.iter().any(|ii| matches!(ii, ImplItem::Fn(f) if matches!(&f.sig.output, ReturnType::Type(_, _, _, r) if type_mentions(r, t))));
                        if self_ty == *t || returns {
                            out.push(format!("MINT-TRAIT {p}:{}: `impl {tr}` for/returning the performer type {t}: a trait impl builds it without a decision (`{t}::from(..)` from any file); delete the impl or list {t}::{tr} in scripts/gates/performer-mints.txt with a reason", line(im.impl_token.span)));
                        }
                    }
                }
                Item::Struct(_) | Item::Enum(_) => {
                    let (name, attrs, sp) = match it { Item::Struct(s) => (s.ident.to_string(), &s.attrs, s.ident.span()), Item::Enum(e) => (e.ident.to_string(), &e.attrs, e.ident.span()), _ => unreachable!() };
                    if !perf.contains(&name) || exempt(&[format!("{name}::derive"), format!("{}::derive", stem(p))]) { continue; }
                    let all: Vec<String> = attrs.iter().flat_map(derives).collect();
                    let bad: Vec<&String> = all.iter().filter(|d| matches!(d.as_str(), "Default" | "Deserialize" | "Clone" | "Copy")).collect();
                    if !bad.is_empty() {
                        out.push(format!("MINT-TRAIT {p}:{}: the performer type {name} derives {}: it can be built from nothing or copied, so one decision licenses many effects (list {name}::derive in scripts/gates/performer-mints.txt with a reason)", line(sp), bad.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(", ")));
                    }
                }
                _ => {}
            }
        }
    }
    // SEALED-IMPL: an impl of a sealed trait anywhere (tests included) but its home, unless it is a seeded mutant's (`#[cfg(feature = "mut_..")]`)
    for (fl, p, all, _live, _) in &per_file {
        if !fl.contains('S') { continue; }
        for it in all {
            let Item::Impl(im) = it else { continue };
            let Some((neg, tp, _)) = &im.trait_ else { continue };
            if neg.is_some() { continue; }
            let tr = last_ident(tp);
            for (st, home_ty, home_file) in &sealed {
                if tr != *st { continue; }
                let ty = ty_ident(&im.self_ty);
                if (ty == *home_ty && p == home_file) || im.attrs.iter().any(mutant_cfg) { continue; }
                out.push(format!("SEALED-IMPL {p}:{}: `impl {st} for {ty}`; the only impl is {home_ty} in {home_file} (a no-op impl mints a Marked with no PUT); a mutant's impl carries #[cfg(feature = \"mut_...\")] on the line above", line(im.impl_token.span)));
            }
        }
    }
    // `P` files: the compiler test of the performer types. `assert_not_impl_any!(path::Type: Clone, Copy)` counts only as a real item of the file: a comment, a
    // string or a `#[cfg(..)]`'d assertion (`#[cfg(any())]` never compiles) is not read.
    for (fl, p, _all, _live, all) in &per_file {
        if !fl.contains('P') { continue; }
        for it in all {
            let Item::Macro(m) = it else { continue };
            if !m.mac.path.is_ident("assert_not_impl_any") || m.attrs.iter().any(|a| a.path().is_ident("cfg") || a.path().is_ident("cfg_attr")) { continue; }
            let (mut ty, mut angle, mut after, mut traits, mut prev_colon): (Option<String>, i32, bool, Vec<String>, bool) = (None, 0, false, vec![], false);
            let toks: Vec<proc_macro2::TokenTree> = m.mac.tokens.clone().into_iter().collect();
            for (k, t) in toks.iter().enumerate() {
                match t {
                    proc_macro2::TokenTree::Punct(pu) if pu.as_char() == '<' && !after => angle += 1,
                    proc_macro2::TokenTree::Punct(pu) if pu.as_char() == '>' && !after => angle -= 1,
                    proc_macro2::TokenTree::Punct(pu) if pu.as_char() == ':' => {
                        let joint = pu.spacing() == proc_macro2::Spacing::Joint;
                        if !after && angle == 0 && !joint && !prev_colon { after = true; }
                        prev_colon = joint;
                    }
                    proc_macro2::TokenTree::Ident(i) => { prev_colon = false; if after { traits.push(i.to_string()); } else if angle == 0 { ty = Some(i.to_string()); } }
                    _ => { prev_colon = false; let _ = k; }
                }
            }
            if let Some(t) = ty { if traits.iter().any(|x| x == "Clone") && traits.iter().any(|x| x == "Copy") { out.push(format!("ASSERTED {t} {p}")); } }
        }
    }
    out.sort(); out.dedup();
    for l in out { println!("{l}"); }
}
