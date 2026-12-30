"""z345 (STATUS ⏰ 168 (a)): every script here that talks to Supabase sends the key on `apikey`, and on
`Authorization: Bearer` only when it is a legacy JWT - a new sb_secret_ / sb_publishable_ key is not a JWT and must
not go on Bearer. Reads the files (no import, no network): python3 tests/test_sb_auth_z345.py"""
import ast, pathlib, re

ROOT = pathlib.Path(__file__).resolve().parent.parent
FILES = ['pipeline/supabase_live.py', 'pipeline/sync_port_to_supabase.py']
LEGACY = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJyb2xlIjoic2VydmljZV9yb2xlIn0.c2lnbmF0dXJl"
OLD_PAIR = re.compile(r'"Authorization":\s*(?:f"Bearer \{(?:self\.)?(?:KEY|key|SERVICE_KEY)\}"|"Bearer " \+ (?:KEY|key))')


def helper_of(src, name):
    tree = ast.parse(src)
    fn = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "_sb_auth"]
    assert len(fn) == 1 and not fn[0].decorator_list, f"{name}: one top-level _sb_auth"
    ns = {}
    exec(compile(ast.Module(body=[fn[0]], type_ignores=[]), name, "exec"), ns)
    calls = sum(1 for c in ast.walk(tree) if isinstance(c, ast.Call) and getattr(c.func, "id", None) == "_sb_auth")
    return ns["_sb_auth"], calls


def test_each_file():
    for rel in FILES:
        src = (ROOT / rel).read_text(encoding="utf-8")
        auth, calls = helper_of(src, rel)
        assert calls >= 1, f"{rel}: the headers come from _sb_auth"
        assert not OLD_PAIR.search(src), f"{rel}: a Supabase key still goes on Bearer unconditionally"
        assert auth(LEGACY) == {"apikey": LEGACY, "Authorization": "Bearer " + LEGACY}, f"{rel}: legacy JWT unchanged"
        for new in ("sb_secret_abc123XYZ", "sb_publishable_abc123XYZ"):
            assert auth(new) == {"apikey": new}, f"{rel}: {new[:10]} goes on apikey only"
        assert auth("") == {"apikey": ""}


if __name__ == "__main__":
    test_each_file()
    print(f"test_sb_auth_z345: {len(FILES)} file(s) OK")
