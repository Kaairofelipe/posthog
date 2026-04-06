from django.db import migrations

WIZARD_CLIENT_ID = "posthog-wizard"


def create_partner_records(apps, schema_editor):
    from django.conf import settings

    OAuthApplication = apps.get_model("posthog", "OAuthApplication")
    ProvisioningPartner = apps.get_model("posthog", "ProvisioningPartner")

    # --- Stripe partner ---
    stripe_client_id = getattr(settings, "STRIPE_POSTHOG_OAUTH_CLIENT_ID", "")
    stripe_secret = getattr(settings, "STRIPE_APP_SECRET_KEY", "")
    stripe_callback = getattr(settings, "STRIPE_ORCHESTRATOR_CALLBACK_URL", "")

    if stripe_client_id:
        try:
            stripe_app = OAuthApplication.objects.get(client_id=stripe_client_id)
        except OAuthApplication.DoesNotExist:
            stripe_app = None

        if stripe_app and not ProvisioningPartner.objects.filter(oauth_application=stripe_app).exists():
            ProvisioningPartner.objects.create(
                oauth_application=stripe_app,
                auth_method="hmac",
                signing_secret=stripe_secret,
                orchestrator_callback_url=stripe_callback,
                partner_type="stripe",
                skip_user_consent=True,
                can_create_accounts=True,
                can_provision_resources=True,
            )

    # --- Wizard partner ---
    wizard_app, _ = OAuthApplication.objects.get_or_create(
        client_id=WIZARD_CLIENT_ID,
        defaults={
            "name": "PostHog Wizard",
            "client_secret": "",
            "client_type": "confidential",
            "authorization_grant_type": "authorization-code",
            "redirect_uris": "http://localhost:*/callback",
            "algorithm": "RS256",
            "is_first_party": True,
        },
    )

    if not ProvisioningPartner.objects.filter(oauth_application=wizard_app).exists():
        ProvisioningPartner.objects.create(
            oauth_application=wizard_app,
            auth_method="pkce",
            partner_type="wizard",
            skip_user_consent=True,
            can_create_accounts=True,
            can_provision_resources=True,
        )


def reverse_partner_records(apps, schema_editor):
    OAuthApplication = apps.get_model("posthog", "OAuthApplication")
    ProvisioningPartner = apps.get_model("posthog", "ProvisioningPartner")

    ProvisioningPartner.objects.filter(partner_type__in=["stripe", "wizard"]).delete()

    OAuthApplication.objects.filter(client_id=WIZARD_CLIENT_ID).delete()


class Migration(migrations.Migration):
    dependencies = [
        ("posthog", "1084_provisioning_partner"),
    ]

    operations = [
        migrations.RunPython(create_partner_records, reverse_partner_records),
    ]
