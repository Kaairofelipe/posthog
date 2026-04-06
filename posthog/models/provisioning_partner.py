from django.db import models

from posthog.helpers.encrypted_fields import EncryptedCharField
from posthog.models.oauth import OAuthApplication
from posthog.models.utils import UUIDModel


class ProvisioningPartner(UUIDModel):
    class AuthMethod(models.TextChoices):
        HMAC = "hmac", "HMAC Signature"
        BEARER = "bearer", "Bearer Token"
        PKCE = "pkce", "OAuth PKCE"

    oauth_application = models.OneToOneField(
        OAuthApplication,
        on_delete=models.CASCADE,
        related_name="provisioning_config",
    )

    auth_method = models.CharField(max_length=20, choices=AuthMethod.choices)

    # HMAC-specific: encrypted at rest using Fernet (same pattern as
    # Integration.sensitive_config, HogFunction.encrypted_inputs).
    signing_secret = EncryptedCharField(max_length=500, blank=True, null=True, default="")

    orchestrator_callback_url = models.URLField(max_length=2048, blank=True, default="")

    partner_type = models.CharField(max_length=50, blank=True, default="")

    skip_user_consent = models.BooleanField(default=False)
    is_active = models.BooleanField(default=True)
    can_create_accounts = models.BooleanField(default=False)
    can_provision_resources = models.BooleanField(default=True)

    rate_limit_account_requests = models.IntegerField(null=True, blank=True)
    rate_limit_token_exchanges = models.IntegerField(null=True, blank=True)
    rate_limit_resource_creates = models.IntegerField(null=True, blank=True)

    created_at = models.DateTimeField(auto_now_add=True)

    class Meta:
        verbose_name = "Provisioning Partner"
        verbose_name_plural = "Provisioning Partners"

    def __str__(self) -> str:
        return f"{self.partner_type or 'unknown'} ({self.auth_method})"
