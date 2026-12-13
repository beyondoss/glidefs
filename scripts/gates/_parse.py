"""Source parsers shared by the rigor gates (gate-sites.py, gate-design.py): comment/string-free text, brace spans, test-code removal."""
import re
TOK = re.compile(r"""//[^\n]*|/\*.*?\*/|(?<![\w])b?r(#*)".*?"\1|b?"(?:[^"\\]|\\.)*"|b?'(?:[^'\\\n]|\\u\{[0-9a-fA-F_]+\}|\\x[0-9a-fA-F]{2}|\\.)'""", re.S)
def code(t):  # text without comments and string/char literals, line numbers kept (one pass: a quote in a comment or a '"' char is not a string)
    def sub(m):
        x = m.group(0)
        return "\n" * x.count("\n") if x.startswith("/") else '""' + "\n" * x.count("\n") if '"' in x[:3] or x.startswith(("r", "b")) else "''"
    return TOK.sub(sub, t)
def span(t, i):
    d = 1
    while i < len(t) and d: d += (t[i] == "{") - (t[i] == "}"); i += 1
    return i
def drop_tests(t):  # blank `#[cfg(test)] mod x { .. }`, #[test] and #[tokio::test] fns
    for pat in (r"#\[cfg\(test\)\]\s*(?:pub(?:\([a-z]+\))?\s+)?mod\s+\w+\s*\{", r"#\[(?:tokio::)?test[^\]]*\](?:\s*#\[[^\]]*\])*\s*(?:pub\s+)?(?:async\s+)?fn\s+\w+[^{;]*\{"):
        while True:
            m = re.search(pat, t)
            if not m: break
            e = span(t, m.end()); t = t[:m.start()] + "\n" * t[m.start():e].count("\n") + t[e:]
    return t
FNRE = re.compile(r"\bfn\s+([A-Za-z_0-9]+)[^{;]*\{")
