"""Bootstrap the local Airflow web admin inside the pinned Airflow container."""
import os

from airflow.providers.fab.auth_manager.cli_commands.utils import get_application_builder
from werkzeug.security import check_password_hash


def main():
    password = os.environ["AIRFLOW_ADMIN_PASSWORD"]
    if not password:
        raise SystemExit("AIRFLOW_ADMIN_PASSWORD is empty")
    with get_application_builder() as builder:
        manager = builder.sm
        admin = manager.find_user(username="admin")
        if admin is None:
            role = manager.find_role("Admin")
            if not role or not manager.add_user("admin", "Admin", "Day28", "admin@day28.local", role, password):
                raise SystemExit("Could not create the Airflow administrator")
        elif not admin.active or "Admin" not in {r.name for r in admin.roles}:
            raise SystemExit("Existing Airflow admin is inactive or lacks the Admin role")
        elif not admin.password or check_password_hash(admin.password, ""):
            if not manager.reset_password(admin.id, password):
                raise SystemExit("Could not replace the empty Airflow admin password")


if __name__ == "__main__":
    main()
