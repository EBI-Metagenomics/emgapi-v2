import pytest
from django.conf import settings
from ninja_jwt.tokens import SlidingToken
from pytest_httpx import HTTPXMock

from emgapiv2.api.auth import (
    authenticate_webin_user,
    validate_webin_username,
)


@pytest.mark.django_db
def test_validate_webin_username():
    # Test valid usernames
    assert validate_webin_username("Webin-12345") is True
    assert validate_webin_username("Webin-09") is True

    # Test with broker prefix
    config = settings.EMG_CONFIG.webin
    assert validate_webin_username(f"{config.broker_prefix}Webin-12345") is True
    assert validate_webin_username(f"{config.broker_prefix}Webin-09") is True

    # Test invalid usernames
    assert validate_webin_username("user123") is False
    assert validate_webin_username("mg-user123") is False


@pytest.mark.django_db
@pytest.mark.parametrize(
    "suffix",
    [
        "Webin-",
        "Webin-12345\n",
        "Webin-\u0661\u0662\u0663\u0664\u0665",
    ],
)
@pytest.mark.parametrize("use_broker_prefix", [False, True])
def test_validate_webin_username_rejects_malformed(
    suffix: str, use_broker_prefix: bool
) -> None:
    prefix = settings.EMG_CONFIG.webin.broker_prefix if use_broker_prefix else ""
    assert validate_webin_username(f"{prefix}{suffix}") is False


@pytest.mark.django_db
def test_malformed_webin_username_is_not_sent_to_auth_endpoint(
    httpx_mock: HTTPXMock,
) -> None:
    # authenticate_webin_user catches httpx.RequestError, so assert no HTTP
    # request was attempted before returning None.
    config = settings.EMG_CONFIG.webin
    assert authenticate_webin_user("Webin-12345\n", "password") is None
    assert (
        authenticate_webin_user(f"{config.broker_prefix}Webin-12345\n", "password")
        is None
    )
    assert httpx_mock.get_requests() == []


@pytest.mark.django_db
def test_webin_user_can_authenticate(httpx_mock):
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=200,
    )
    # Mock the response from the authentication endpoint
    # Test successful authentication
    webin_id = authenticate_webin_user("Webin-12345", "password")
    assert webin_id == "Webin-12345"


@pytest.mark.django_db
def test_broker_user_can_authenticate_as_webin(httpx_mock):
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=200,
    )
    # Test with broker prefix
    config = settings.EMG_CONFIG.webin
    webin_id = authenticate_webin_user(f"{config.broker_prefix}Webin-12345", "password")
    assert webin_id == "Webin-12345"

    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=401,
    )
    # Test failed authentication
    webin_id = authenticate_webin_user("Webin-12345", "wrong-password")
    assert webin_id is None

    # Test invalid username
    webin_id = authenticate_webin_user("user123", "password")
    assert webin_id is None


@pytest.mark.django_db
def test_token_endpoint(ninja_api_client, webin_private_study, httpx_mock):
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=200,
    )

    # Test successful token generation
    response = ninja_api_client.post(
        "/auth/sliding",
        json={"username": webin_private_study.webin_submitter, "password": "password"},
    )
    assert response.status_code == 200
    data = response.json()
    assert "token" in data
    assert data["token_type"] == "sliding"

    # Verify the token
    token = data["token"]
    validated_token = SlidingToken(token)
    assert validated_token.get("username") == webin_private_study.webin_submitter
    assert validated_token.get("is_admin") is None

    # Test refresh
    response = ninja_api_client.post(
        "/auth/sliding/refresh",
        json={"token": token},
    )
    assert response.status_code == 200
    data = response.json()
    assert "token" in data
    validated_token = SlidingToken(token)
    assert validated_token.get("username") == webin_private_study.webin_submitter

    # Test failed authentication
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=401,
    )
    response = ninja_api_client.post(
        "/auth/sliding",
        json={
            "username": webin_private_study.webin_submitter,
            "password": "wrong-password",
        },
    )
    assert response.status_code == 401


@pytest.mark.django_db
def test_emg_webin_account_gets_admin_claim(ninja_api_client, httpx_mock, monkeypatch):
    admin_account = "Webin-12345"
    monkeypatch.setattr(settings.EMG_CONFIG.webin, "emg_webin_account", admin_account)
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=200,
    )

    response = ninja_api_client.post(
        "/auth/sliding",
        json={"username": admin_account, "password": "password"},
    )

    assert response.status_code == 200
    token = SlidingToken(response.json()["token"])
    assert token["username"] == admin_account
    assert token["is_admin"] is True

    refreshed = ninja_api_client.post(
        "/auth/sliding/refresh",
        json={"token": str(token)},
    )
    assert refreshed.status_code == 200
    assert SlidingToken(refreshed.json()["token"])["is_admin"] is True


@pytest.mark.django_db
def test_token_endpoint_as_broker(ninja_api_client, webin_private_study, httpx_mock):
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=200,
    )

    # Test successful token generation as broker
    config = settings.EMG_CONFIG.webin
    webin_broker = f"{config.broker_prefix}{webin_private_study.webin_submitter}"

    response = ninja_api_client.post(
        "/auth/sliding",
        json={"username": webin_broker, "password": "password"},
    )
    assert response.status_code == 200
    data = response.json()
    assert "token" in data
    assert data["token_type"] == "sliding"

    # Verify the token
    token = data["token"]
    validated_token = SlidingToken(token)
    assert validated_token.get("username") == webin_private_study.webin_submitter
    assert config.broker_prefix not in validated_token.get("username")


@pytest.mark.django_db
def test_account_endpoint(ninja_api_client, httpx_mock, private_webin):
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=200,
        is_reusable=True,
    )
    httpx_mock.add_response(
        url="http://fake-auth.example.com/token",
        status_code=200,
        text="fake-token",
        is_reusable=True,
    )
    httpx_mock.add_response(
        url="http://fake-auth.example.com/account",
        status_code=200,
        json={
            "submissionContacts": [
                {"emailAddress": "hello@example.org", "mainContact": True}
            ]
        },
        is_reusable=True,
    )
    # Text successful fetch of accounts data
    response = ninja_api_client.post(
        "/auth/account",
        json={"username": private_webin, "password": "password"},
    )
    assert response.status_code == 200
    data = response.json()
    assert "hello@example.org" in data[0]["email_address"]

    # Test fetch with bad creds
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=401,
    )
    response = ninja_api_client.post(
        "/auth/account",
        json={"username": private_webin, "password": "password"},
    )
    assert response.status_code == 401
    assert response.json() == {"detail": "Invalid credentials"}

    # Test fetch if token is bad
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=200,
    )
    httpx_mock.add_response(
        url="http://fake-auth.example.com/token",
        status_code=401,
        text="no token for you",
    )
    response = ninja_api_client.post(
        "/auth/account",
        json={"username": private_webin, "password": "password"},
    )
    assert response.status_code == 401
    assert response.json() == {"detail": "Failed to fetch account details"}

    # Test fetch if account detail is bad
    httpx_mock.add_response(
        url="http://fake-auth.example.com/auth",
        status_code=200,
    )
    httpx_mock.add_response(
        url="http://fake-auth.example.com/token",
        status_code=200,
        text="fake-token",
    )
    httpx_mock.add_response(
        url="http://fake-auth.example.com/account",
        status_code=401,
    )
    response = ninja_api_client.post(
        "/auth/account",
        json={"username": private_webin, "password": "password"},
    )
    assert response.status_code == 401
    assert response.json() == {"detail": "Failed to fetch account details"}
