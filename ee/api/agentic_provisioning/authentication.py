from __future__ import annotations

import re
import hmac
import time
import hashlib

from django.conf import settings
from django.http.request import RawPostDataException
from django.utils import timezone

import structlog
from rest_framework.authentication import BaseAuthentication
from rest_framework.exceptions import AuthenticationFailed
from rest_framework.request import Request

from posthog.exceptions_capture import capture_exception
from posthog.models.oauth import OAuthApplication, find_oauth_access_token
from posthog.models.provisioning_partner import ProvisioningPartner

logger = structlog.get_logger(__name__)

BEARER_PREFIX = "Bearer "
SIGNATURE_HEADER = "HTTP_STRIPE_SIGNATURE"
MAX_TIMESTAMP_DRIFT_SECONDS = 300


class ProvisioningAuthentication(BaseAuthentication):
    """Authenticates provisioning requests by identifying the partner
    and dispatching to the correct auth strategy.

    Sets request.auth to the ProvisioningPartner instance on success.
    Returns None if no partner can be identified (allows legacy fallback).
    """

    def authenticate(self, request: Request):
        partner = self._identify_partner(request)
        if partner is None:
            return None

        if partner.auth_method == ProvisioningPartner.AuthMethod.HMAC:
            user = self._verify_hmac(request, partner)
            return (user, partner)
        elif partner.auth_method == ProvisioningPartner.AuthMethod.BEARER:
            user = self._verify_bearer(request, partner)
            return (user, partner)
        elif partner.auth_method == ProvisioningPartner.AuthMethod.PKCE:
            return self._verify_pkce(request, partner)

        return None

    def _identify_partner(self, request: Request) -> ProvisioningPartner | None:
        # 1. Check for HMAC signature header -> look up partner by signing secret verification
        if request.META.get(SIGNATURE_HEADER):
            return self._identify_hmac_partner(request)

        # 2. Check for Bearer token -> look up OAuthApplication -> ProvisioningPartner
        auth_header = request.META.get("HTTP_AUTHORIZATION", "")
        if auth_header.startswith(BEARER_PREFIX):
            return self._identify_bearer_partner(auth_header)

        # 3. Check for client_id in request body (PKCE public clients)
        client_id = request.data.get("client_id") or request.query_params.get("client_id")
        if client_id:
            return self._identify_pkce_partner(client_id)

        return None

    def _identify_hmac_partner(self, request: Request) -> ProvisioningPartner | None:
        """Try each HMAC partner's signing secret to find a match."""
        partners = ProvisioningPartner.objects.filter(
            auth_method=ProvisioningPartner.AuthMethod.HMAC,
        ).exclude(signing_secret="")

        sig_header = request.META.get(SIGNATURE_HEADER, "")
        parsed = _parse_signature_header(sig_header)
        if parsed is None:
            return None

        timestamp_str, signature_hex = parsed
        body = _get_raw_body(request)
        if body is None:
            return None

        for partner in partners:
            if not partner.signing_secret:
                continue
            expected = _compute_hmac(partner.signing_secret, timestamp_str, body)
            if hmac.compare_digest(expected.lower(), signature_hex.lower()):
                return partner

        return None

    def _identify_bearer_partner(self, auth_header: str) -> ProvisioningPartner | None:
        """Look up partner via Bearer token -> OAuthApplication -> ProvisioningPartner."""
        token_value = auth_header[len(BEARER_PREFIX) :].strip()
        if not token_value:
            return None

        access_token = find_oauth_access_token(token_value)
        if access_token is None:
            return None

        if access_token.expires and access_token.expires < timezone.now():
            return None

        app = access_token.application
        if app is None:
            return None

        try:
            return app.provisioning_config
        except ProvisioningPartner.DoesNotExist:
            return None

    def _identify_pkce_partner(self, client_id: str) -> ProvisioningPartner | None:
        """Look up partner via client_id -> OAuthApplication -> ProvisioningPartner."""
        try:
            app = OAuthApplication.objects.get(client_id=client_id)
            return app.provisioning_config
        except (OAuthApplication.DoesNotExist, ProvisioningPartner.DoesNotExist):
            return None

    def _verify_hmac(self, request: Request, partner: ProvisioningPartner):
        """Verify HMAC signature. Returns a sentinel user object for HMAC-only endpoints."""
        sig_header = request.META.get(SIGNATURE_HEADER, "")
        parsed = _parse_signature_header(sig_header)
        if parsed is None:
            raise AuthenticationFailed("Missing or malformed signature header")

        timestamp_str, signature_hex = parsed
        timestamp = int(timestamp_str)
        if abs(int(time.time()) - timestamp) > MAX_TIMESTAMP_DRIFT_SECONDS:
            raise AuthenticationFailed("Timestamp too old or too far in the future")

        body = _get_raw_body(request)
        if body is None:
            raise AuthenticationFailed("Unable to read request body for signature verification")

        expected = _compute_hmac(partner.signing_secret, timestamp_str, body)
        if not hmac.compare_digest(expected.lower(), signature_hex.lower()):
            raise AuthenticationFailed("Signature verification failed")

        # HMAC authenticates the partner, not a specific user.
        # Return None as user - Bearer auth on resource endpoints identifies the user.
        return None

    def _verify_bearer(self, request: Request, partner: ProvisioningPartner):
        """Verify Bearer token belongs to the partner's OAuth app. Returns the token's user."""
        auth_header = request.META.get("HTTP_AUTHORIZATION", "")
        if not auth_header.startswith(BEARER_PREFIX):
            raise AuthenticationFailed("Missing bearer token")

        token_value = auth_header[len(BEARER_PREFIX) :].strip()
        if not token_value:
            raise AuthenticationFailed("Missing bearer token")

        access_token = find_oauth_access_token(token_value)
        if access_token is None:
            raise AuthenticationFailed("Invalid access token")

        if access_token.expires and access_token.expires < timezone.now():
            raise AuthenticationFailed("Access token expired")

        if access_token.application_id != partner.oauth_application_id:
            raise AuthenticationFailed("Token not issued for this partner")

        return access_token.user

    def _verify_pkce(self, request: Request, partner: ProvisioningPartner):
        """PKCE partners identify via client_id. No per-request secret.

        For account_requests: client_id identifies the partner, code_challenge is stored.
        For oauth/token: code_verifier is verified against stored code_challenge.
        For resource endpoints: Bearer token is used (handled by _identify_bearer_partner).

        Returns (None, partner) since there's no authenticated user at this stage.
        """
        return (None, partner)


# --- Legacy auth (kept for backward compatibility) ---


class StripeProvisioningBearerAuthentication(BaseAuthentication):
    def authenticate(self, request: Request):
        auth_header = request.META.get("HTTP_AUTHORIZATION", "")
        if not auth_header.startswith(BEARER_PREFIX):
            return None

        token_value = auth_header[len(BEARER_PREFIX) :].strip()
        if not token_value:
            return None

        access_token = find_oauth_access_token(token_value)
        if access_token is None:
            raise AuthenticationFailed("Invalid access token")

        if access_token.expires and access_token.expires < timezone.now():
            raise AuthenticationFailed("Access token expired")

        if not _is_stripe_oauth_app(access_token.application):
            raise AuthenticationFailed("Token not issued for Stripe provisioning")

        return (access_token.user, access_token)


def _is_stripe_oauth_app(app) -> bool:
    if app is None:
        return False
    return app.client_id == settings.STRIPE_POSTHOG_OAUTH_CLIENT_ID


# --- Shared helpers ---

_SIG_RE = re.compile(r"t=(\d+),v1=([0-9a-fA-F]{64})")


def _parse_signature_header(header: str) -> tuple[str, str] | None:
    m = _SIG_RE.search(header)
    if not m:
        return None
    return m.group(1), m.group(2)


def _compute_hmac(secret: str, timestamp_str: str, body: bytes) -> str:
    mac = hmac.new(secret.encode(), digestmod=hashlib.sha256)
    mac.update(f"{timestamp_str}.".encode())
    mac.update(body)
    return mac.digest().hex()


def _get_raw_body(request: Request) -> bytes | None:
    django_request = getattr(request, "_request", request)
    if hasattr(django_request, "_body"):
        return django_request._body
    try:
        return django_request.body
    except RawPostDataException:
        capture_exception(
            Exception("Request body stream consumed before signature verification"),
            {"endpoint": request.path},
        )
        return None
