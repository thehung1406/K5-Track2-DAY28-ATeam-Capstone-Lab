import time
import pytest

jwt = pytest.importorskip("jwt")
from shared.auth import AuthError, issue_token, verify_token

SECRET = "test-secret"

def test_valid_token_and_invalid_signature():
    token = issue_token("u1", "analyst", 60, SECRET)
    assert verify_token(token, SECRET).role == "analyst"
    with pytest.raises(AuthError): verify_token(token, "wrong")

def test_expired_wrong_issuer_missing_claim_and_unknown_role():
    now = int(time.time())
    cases = [
        {"iss":"vin-day28","sub":"u","role":"viewer","iat":now-10,"exp":now-1},
        {"iss":"wrong","sub":"u","role":"viewer","iat":now,"exp":now+60},
        {"iss":"vin-day28","sub":"u","iat":now,"exp":now+60},
        {"iss":"vin-day28","sub":"u","role":"unknown","iat":now,"exp":now+60},
    ]
    for payload in cases:
        with pytest.raises(AuthError): verify_token(jwt.encode(payload, SECRET, algorithm="HS256"), SECRET)

def test_none_algorithm_is_rejected():
    token = jwt.encode({"iss":"vin-day28","sub":"u","role":"viewer","iat":1,"exp":9999999999}, key="", algorithm="none")
    with pytest.raises(AuthError): verify_token(token, SECRET)
