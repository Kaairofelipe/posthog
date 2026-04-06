from django.db import migrations, models


class Migration(migrations.Migration):
    dependencies = [
        ("posthog", "1085_provisioning_partner_data"),
    ]

    operations = [
        migrations.AddField(
            model_name="provisioningpartner",
            name="is_active",
            field=models.BooleanField(default=True),
        ),
    ]
