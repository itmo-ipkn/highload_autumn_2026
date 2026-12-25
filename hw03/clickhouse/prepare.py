"""Fill the student's two SQL expressions and generate local credentials once."""
from hashlib import sha256
import os
from pathlib import Path
import re
import secrets


def expression(name):
    value = os.getenv(name, "").strip()
    if not value or not re.fullmatch(r"[a-zA-Z0-9_(), .]+", value):
        raise SystemExit(f"Fill {name} in .env with a column, function or tuple of columns")
    return value


def password(name):
    path = Path("/run/local") / name
    if not path.exists():
        path.write_text(secrets.token_hex(24))
        path.chmod(0o400)
        os.chown(path, 101, 101)
    return path.read_text().strip()


partition = expression("CH_PARTITION_BY")
order = expression("CH_ORDER_BY")
password("default")
digest = sha256(password("analyst_ro").encode()).hexdigest()
for source in sorted(Path("/templates").glob("0*.sql")):
    sql = source.read_text().replace("{{PARTITION_BY}}", partition).replace("{{ORDER_BY}}", order)
    sql = sql.replace("{{ANALYST_HASH}}", digest)
    target = Path("/init") / source.name
    target.write_text(sql)
    target.chmod(0o400)
    os.chown(target, 101, 101)
    print("Prepared", target.name)
