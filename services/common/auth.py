"""JWT dùng chung (HS256, iss=vin-day28) và ma trận quyền công cụ. MỖI service tự verify, không tin service khác."""
import os
import time

import jwt

ISSUER = "vin-day28"
ALG = "HS256"
ROLES = {"viewer", "analyst", "admin", "research"}
ROLE_RANK = {"viewer": 0, "analyst": 1, "admin": 2}

# Ma trận quyền (docs/API-SPEC.md)
TOOL_ROLES = {
    "describe_dataset": {"viewer", "analyst", "admin", "research"},
    "read_crm": {"viewer", "analyst", "admin"},
    "read_erp": {"analyst", "admin"},
    "query_gold": {"viewer", "analyst", "admin"},
    "get_lineage": {"viewer", "analyst", "admin"},
    "search_documents": {"viewer", "analyst", "admin", "research"},
    "get_document": {"viewer", "analyst", "admin", "research"},
    "create_credit_request": {"analyst", "admin"},
    "run_python": {"viewer", "analyst", "admin"},
    "ask_research_agent": {"analyst", "admin"},
}


class AuthError(Exception):
    def __init__(self, msg: str, status: int = 401):
        super().__init__(msg)
        self.status = status


def _secret() -> str:
    s = os.environ.get("JWT_SECRET", "")
    if len(s) < 16:
        raise RuntimeError("JWT_SECRET chưa đặt")
    return s


def issue(sub: str, role: str, ttl: int = 3600) -> str:
    if role not in ROLES:
        raise ValueError(f"role lạ: {role}")
    now = int(time.time())
    return jwt.encode({"iss": ISSUER, "sub": sub, "role": role, "iat": now, "exp": now + ttl}, _secret(), algorithm=ALG)


def verify(token: str) -> dict:
    """Thuật toán cố định HS256 (không nhận 'none'), đúng issuer, bắt buộc exp/sub/role, role thuộc tập biết trước."""
    if not token:
        raise AuthError("thiếu token")
    try:
        claims = jwt.decode(token, _secret(), algorithms=[ALG], issuer=ISSUER,
                            options={"require": ["exp", "sub", "role", "iat", "iss"]})
    except jwt.ExpiredSignatureError as e:
        raise AuthError("token hết hạn") from e
    except jwt.PyJWTError as e:
        raise AuthError(f"token không hợp lệ: {type(e).__name__}") from e
    if claims.get("role") not in ROLES:
        raise AuthError("role không hợp lệ", 403)
    return claims


def bearer(header_value: str | None) -> str:
    v = (header_value or "").strip()
    return v[7:].strip() if v.lower().startswith("bearer ") else v


def allowed(tool: str, role: str) -> bool:
    return role in TOOL_ROLES.get(tool, set())


def doc_roles_for(role: str) -> list[str]:
    """min_role mà người gọi được thấy (viewer < analyst < admin; research ~ analyst cho tài liệu)."""
    rank = ROLE_RANK.get("analyst" if role == "research" else role, 0)
    return [r for r, k in ROLE_RANK.items() if k <= rank]
