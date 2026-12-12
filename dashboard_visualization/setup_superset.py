"""Safe host-side bootstrap and verification script for AtmoSync Apache Superset."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import textwrap
import urllib.request
from pathlib import Path

from dotenv import dotenv_values

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CONTAINER = "atmosync-superset"
VIEWER_ROLE_NAME = "AtmoSync Viewer"
ANALYST_ROLE_NAME = "AtmoSync Analyst"
MARTS_TABLES = (
    "dim_containers",
    "fct_sensor_readings",
    "mart_container_health_summary",
    "mart_at_risk_containers",
    "mart_market_arbitrage",
)
VIEWER_READ_ONLY_PERMISSIONS: tuple[tuple[str, str], ...] = (
    ("menu_access", "Home"),
    ("menu_access", "Dashboards"),
    ("can_get", "MenuApi"),
    ("can_read", "Dashboard"),
    ("can_read", "Chart"),
    ("can_read", "Dataset"),
    ("can_dashboard", "Superset"),
    ("can_slice", "Superset"),
    ("can_explore_json", "Superset"),
    ("can_query", "Api"),
    ("can_query_form_data", "Api"),
    ("can_time_range", "Api"),
    ("can_get", "Datasource"),
    ("can_get_column_values", "Datasource"),
    ("can_drill", "Dashboard"),
    ("can_view_chart_as_table", "Dashboard"),
    ("can_view_query", "Dashboard"),
    ("can_read", "DashboardFilterStateRestApi"),
    ("can_write", "DashboardFilterStateRestApi"),
    ("can_read", "DashboardPermalinkRestApi"),
    ("can_get_value", "KV"),
    ("can_read", "CssTemplate"),
    ("can_read", "Tag"),
    ("can_list", "DynamicPlugin"),
    ("can_show", "DynamicPlugin"),
    ("can_list", "AsyncEventsRestApi"),
    ("can_read", "AvailableDomains"),
    ("can_read", "SecurityRestApi"),
    ("can_userinfo", "UserDBModelView"),
    ("can_log", "Superset"),
)
ANALYST_EXTRA_PERMISSIONS: tuple[tuple[str, str], ...] = (
    ("menu_access", "Charts"),
    ("menu_access", "Datasets"),
    ("can_write", "Dashboard"),
    ("can_write", "Chart"),
    ("can_export", "Chart"),
    ("can_export", "Dashboard"),
    ("can_csv", "Superset"),
    ("can_explore", "Superset"),
    ("can_read", "Explore"),
    ("can_read", "ExploreFormDataRestApi"),
    ("can_write", "ExploreFormDataRestApi"),
    ("can_read", "ExplorePermalinkRestApi"),
    ("can_write", "ExplorePermalinkRestApi"),
    ("can_external_metadata", "Datasource"),
    ("can_external_metadata_by_name", "Datasource"),
    ("can_fetch_datasource_metadata", "Superset"),
    ("can_samples", "Datasource"),
    ("can_read", "Database"),
    ("can_sqllab", "Superset"),
    ("can_sqllab_history", "Superset"),
    ("can_read", "SQLLab"),
    ("can_execute_sql_query", "SQLLab"),
    ("can_get_results", "SQLLab"),
    ("can_export_csv", "SQLLab"),
    ("can_format_sql", "SQLLab"),
    ("can_list", "SavedQuery"),
    ("can_read", "SavedQuery"),
    ("can_show", "SavedQuery"),
    ("can_add", "SavedQuery"),
    ("can_edit", "SavedQuery"),
    ("can_delete", "SavedQuery"),
    ("can_export", "SavedQuery"),
)
FORBIDDEN_VIEWER_PERMISSIONS: tuple[tuple[str, str], ...] = (
    ("can_write", "Dashboard"),
    ("can_write", "Chart"),
    ("can_write", "Dataset"),
    ("can_write", "Database"),
    ("can_write", "SavedQuery"),
    ("can_write", "CssTemplate"),
    ("can_write", "DynamicPlugin"),
    ("can_write", "Row Level Security"),
    ("can_csv_upload", "Database"),
    ("can_excel_upload", "Database"),
    ("can_columnar_upload", "Database"),
    ("can_add", "SavedQuery"),
    ("can_edit", "SavedQuery"),
    ("can_delete", "SavedQuery"),
    ("can_execute_sql_query", "SQLLab"),
    ("can_read", "SQLLab"),
    ("can_sqllab", "Superset"),
    ("can_add", "UserDBModelView"),
    ("can_edit", "UserDBModelView"),
    ("can_list", "UserDBModelView"),
    ("can_show", "UserDBModelView"),
    ("can_grant_guest_token", "SecurityRestApi"),
    ("menu_access", "Databases"),
    ("menu_access", "Security"),
    ("menu_access", "List Users"),
    ("menu_access", "List Roles"),
    ("all_datasource_access", "all_datasource_access"),
    ("all_database_access", "all_database_access"),
)


def run_step(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(cmd, text=True, check=False)
    if check and result.returncode != 0:
        raise RuntimeError(f"Command failed (exit={result.returncode}): {' '.join(cmd)}")
    return result


def check_health(url: str = "http://127.0.0.1:8088/health") -> None:
    opener = (
        urllib.request.build_opener(urllib.request.ProxyHandler({}))
        if ("127.0.0.1" in url or "localhost" in url)
        else urllib.request.build_opener()
    )
    with opener.open(url, timeout=10) as resp:
        body = resp.read().decode("utf-8", errors="replace").strip()
        if resp.status != 200:
            raise RuntimeError(f"Unexpected health status {resp.status}: {body}")
        print(f"SUPERSET_HEALTH_OK: status={resp.status} body={body!r}")


def test_pg_from_container(pg_host: str, env: dict[str, str | None]) -> bool:
    payload = json.dumps(
        {
            "host": pg_host,
            "port": int(env.get("PGPORT") or "5432"),
            "dbname": env["PGDATABASE"],
            "user": env["PGUSER"],
            "password": env["PGPASSWORD"],
        }
    )
    probe_code = textwrap.dedent(
        """
        import json, sys, psycopg2
        cfg = json.load(sys.stdin)
        conn = psycopg2.connect(**cfg, connect_timeout=5)
        cur = conn.cursor()
        cur.execute("SELECT current_database(), COUNT(*) FROM marts.fct_sensor_readings")
        print("PG_CONNECT_OK:", cur.fetchone())
        conn.close()
        """
    )
    res = subprocess.run(
        ["docker", "exec", "-i", CONTAINER, "python", "-c", probe_code],
        input=payload,
        text=True,
        check=False,
    )
    return res.returncode == 0


def register_database_and_datasets(pg_host: str, env: dict[str, str | None]) -> None:
    payload = json.dumps(
        {
            "host": pg_host,
            "port": int(env.get("PGPORT") or "5432"),
            "dbname": env["PGDATABASE"],
            "user": env["PGUSER"],
            "password": env["PGPASSWORD"],
            "tables": list(MARTS_TABLES),
        }
    )
    reg_code = textwrap.dedent(
        """
        import json, sys
        from sqlalchemy import text
        from sqlalchemy.engine import URL
        from superset.app import create_app

        cfg = json.load(sys.stdin)
        app = create_app()

        with app.app_context():
            from superset import db
            from superset.models.core import Database
            from superset.connectors.sqla.models import SqlaTable

            uri = URL.create(
                drivername="postgresql+psycopg2",
                username=cfg["user"],
                password=cfg["password"],
                host=cfg["host"],
                port=cfg["port"],
                database=cfg["dbname"],
            ).render_as_string(hide_password=False)

            database = db.session.query(Database).filter_by(database_name="AtmoSync PostgreSQL").first()
            if database is None:
                database = Database(database_name="AtmoSync PostgreSQL", expose_in_sqllab=True)
                db.session.add(database)
            database.set_sqlalchemy_uri(uri)
            database.expose_in_sqllab = True
            database.allow_ctas = False
            database.allow_cvas = False
            database.allow_dml = False
            db.session.commit()

            with database.get_sqla_engine() as engine:
                with engine.connect() as conn:
                    for tbl in cfg["tables"]:
                        cnt = conn.execute(text(f"SELECT COUNT(*) FROM marts.{tbl}")).scalar_one()
                        print(f"SELECT_OK marts.{tbl}: {cnt} rows")

            for tbl in cfg["tables"]:
                ds = (
                    db.session.query(SqlaTable)
                    .filter_by(database_id=database.id, schema="marts", table_name=tbl)
                    .first()
                )
                if ds is None:
                    ds = SqlaTable(database=database, schema="marts", table_name=tbl)
                    db.session.add(ds)
                    db.session.commit()
                ds.fetch_metadata()
                db.session.commit()
                print(f"DATASET_REGISTERED marts.{tbl} (id={ds.id}, cols={len(ds.columns)})")
        """
    )
    res = subprocess.run(
        ["docker", "exec", "-i", CONTAINER, "python", "-c", reg_code],
        input=payload,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError("Failed to register PostgreSQL database/datasets in Superset")


def ensure_viewer_role(env: dict[str, str | None]) -> None:
    """Create or sync a strict read-only dashboard viewer role (idempotent)."""
    payload = json.dumps(
        {
            "role_name": VIEWER_ROLE_NAME,
            "base_perms": [list(p) for p in VIEWER_READ_ONLY_PERMISSIONS],
            "tables": list(MARTS_TABLES),
            "viewer_username": (env.get("SUPERSET_VIEWER_USERNAME") or "").strip(),
            "viewer_password": env.get("SUPERSET_VIEWER_PASSWORD") or "",
            "viewer_firstname": (env.get("SUPERSET_VIEWER_FIRSTNAME") or "AtmoSync").strip(),
            "viewer_lastname": (env.get("SUPERSET_VIEWER_LASTNAME") or "Viewer").strip(),
            "viewer_email": (env.get("SUPERSET_VIEWER_EMAIL") or "viewer@atmosync.local").strip(),
        }
    )
    role_code = textwrap.dedent(
        """
        import json, sys
        from superset.app import create_app

        cfg = json.load(sys.stdin)
        app = create_app()

        with app.app_context():
            from superset import db, security_manager as sm
            from superset.connectors.sqla.models import SqlaTable
            from superset.models.core import Database

            role = sm.find_role(cfg["role_name"])
            if role is None:
                role = sm.add_role(cfg["role_name"])

            desired_pvms = []
            for perm_name, view_name in cfg["base_perms"]:
                pvm = sm.find_permission_view_menu(perm_name, view_name)
                if pvm is None:
                    raise RuntimeError(f"Missing Superset PVM: {perm_name}::{view_name}")
                desired_pvms.append(pvm)

            database = db.session.query(Database).filter_by(database_name="AtmoSync PostgreSQL").first()
            assert database is not None, "Missing AtmoSync PostgreSQL database"
            for tbl in cfg["tables"]:
                ds = db.session.query(SqlaTable).filter_by(database_id=database.id, schema="marts", table_name=tbl).first()
                assert ds is not None and ds.perm, f"Missing dataset permission for marts.{tbl}"
                pvm = sm.find_permission_view_menu("datasource_access", ds.perm)
                if pvm is None:
                    pvm = sm.add_permission_view_menu("datasource_access", ds.perm)
                desired_pvms.append(pvm)

            role.permissions = list(dict.fromkeys(desired_pvms))
            db.session.commit()
            print(f"ROLE_CONFIGURED {role.name}: {len(role.permissions)} read-only permissions")

            v_user = cfg["viewer_username"]
            v_pass = cfg["viewer_password"]
            if v_user and v_pass:
                user = sm.find_user(username=v_user)
                if user is None:
                    sm.add_user(
                        username=v_user,
                        first_name=cfg["viewer_firstname"],
                        last_name=cfg["viewer_lastname"],
                        email=cfg["viewer_email"],
                        role=role,
                        password=v_pass,
                    )
                    print(f"VIEWER_USER_CREATED: {v_user}")
                else:
                    user.roles = [role]
                    db.session.commit()
                    print(f"VIEWER_USER_SYNCED: {v_user}")
        """
    )
    res = subprocess.run(
        ["docker", "exec", "-i", CONTAINER, "python", "-c", role_code],
        input=payload,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"Failed to configure {VIEWER_ROLE_NAME} role in Superset")


def ensure_analyst_role(env: dict[str, str | None]) -> None:
    """Create or sync the AtmoSync Analyst role scoped to marts datasets, dashboards, and SQL Lab."""
    payload = json.dumps(
        {
            "role_name": ANALYST_ROLE_NAME,
            "base_perms": [list(p) for p in (VIEWER_READ_ONLY_PERMISSIONS + ANALYST_EXTRA_PERMISSIONS)],
            "tables": list(MARTS_TABLES),
            "analyst_username": (env.get("SUPERSET_ANALYST_USERNAME") or "").strip(),
            "analyst_password": env.get("SUPERSET_ANALYST_PASSWORD") or "",
            "analyst_firstname": (env.get("SUPERSET_ANALYST_FIRSTNAME") or "AtmoSync").strip(),
            "analyst_lastname": (env.get("SUPERSET_ANALYST_LASTNAME") or "Analyst").strip(),
            "analyst_email": (env.get("SUPERSET_ANALYST_EMAIL") or "analyst@atmosync.local").strip(),
        }
    )
    role_code = textwrap.dedent(
        """
        import json, sys
        from superset.app import create_app

        cfg = json.load(sys.stdin)
        app = create_app()

        with app.app_context():
            from superset import db, security_manager as sm
            from superset.connectors.sqla.models import SqlaTable
            from superset.models.core import Database

            role = sm.find_role(cfg["role_name"])
            if role is None:
                role = sm.add_role(cfg["role_name"])

            desired_pvms = []
            for perm_name, view_name in cfg["base_perms"]:
                pvm = sm.find_permission_view_menu(perm_name, view_name)
                if pvm is None:
                    raise RuntimeError(f"Missing Superset PVM for analyst role: {perm_name}::{view_name}")
                desired_pvms.append(pvm)

            database = db.session.query(Database).filter_by(database_name="AtmoSync PostgreSQL").first()
            assert database is not None, "Missing AtmoSync PostgreSQL database"

            schema_perm = f"[{database.database_name}].[marts]"
            schema_pvm = sm.find_permission_view_menu("schema_access", schema_perm)
            if schema_pvm is None:
                schema_pvm = sm.add_permission_view_menu("schema_access", schema_perm)
            desired_pvms.append(schema_pvm)

            for tbl in cfg["tables"]:
                ds = db.session.query(SqlaTable).filter_by(database_id=database.id, schema="marts", table_name=tbl).first()
                assert ds is not None and ds.perm, f"Missing dataset permission for marts.{tbl}"
                pvm = sm.find_permission_view_menu("datasource_access", ds.perm)
                if pvm is None:
                    pvm = sm.add_permission_view_menu("datasource_access", ds.perm)
                desired_pvms.append(pvm)

            role.permissions = list(dict.fromkeys(desired_pvms))
            db.session.commit()
            print(f"ROLE_CONFIGURED {role.name}: {len(role.permissions)} analyst permissions")

            a_user = cfg["analyst_username"]
            a_pass = cfg["analyst_password"]
            if a_user and a_pass:
                user = sm.find_user(username=a_user)
                if user is None:
                    sm.add_user(
                        username=a_user,
                        first_name=cfg["analyst_firstname"],
                        last_name=cfg["analyst_lastname"],
                        email=cfg["analyst_email"],
                        role=role,
                        password=a_pass,
                    )
                    print(f"ANALYST_USER_CREATED: {a_user}")
                else:
                    user.roles = [role]
                    db.session.commit()
                    print(f"ANALYST_USER_SYNCED: {a_user}")
        """
    )
    res = subprocess.run(
        ["docker", "exec", "-i", CONTAINER, "python", "-c", role_code],
        input=payload,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        raise RuntimeError(f"Failed to configure {ANALYST_ROLE_NAME} role in Superset")


def main() -> int:
    parser = argparse.ArgumentParser(description="Initialize AtmoSync Superset metadata and datasets.")
    parser.add_argument("--pg-host", default="host.docker.internal", help="PostgreSQL host reachable from Superset")
    parser.add_argument("--verify-only", action="store_true", help="Only verify health and existing registered datasets")
    args = parser.parse_args()

    env = dotenv_values(PROJECT_ROOT / ".env")

    if not args.verify_only:
        print("=== 1. superset db upgrade ===")
        run_step(["docker", "exec", CONTAINER, "superset", "db", "upgrade"])

        print("=== 2. create-admin (idempotent) ===")
        admin_res = subprocess.run(
            [
                "docker",
                "exec",
                CONTAINER,
                "superset",
                "fab",
                "create-admin",
                "--username",
                env["SUPERSET_ADMIN_USERNAME"] or "admin",
                "--firstname",
                env["SUPERSET_ADMIN_FIRSTNAME"] or "AtmoSync",
                "--lastname",
                env["SUPERSET_ADMIN_LASTNAME"] or "Admin",
                "--email",
                env["SUPERSET_ADMIN_EMAIL"] or "admin@atmosync.local",
                "--password",
                env["SUPERSET_ADMIN_PASSWORD"] or "",
            ],
            text=True,
            capture_output=True,
            check=False,
        )
        print(admin_res.stdout.strip())
        if admin_res.returncode != 0 and "already exists" not in (admin_res.stdout + admin_res.stderr).lower():
            print(admin_res.stderr, file=sys.stderr)
            return admin_res.returncode

        print("=== 3. superset init ===")
        run_step(["docker", "exec", CONTAINER, "superset", "init"])

    print("=== 4. Superset /health ===")
    check_health()

    print(f"=== 5. Test PostgreSQL connectivity from container ({args.pg_host}) ===")
    if not test_pg_from_container(args.pg_host, env):
        print(f"ERROR: PostgreSQL connectivity failed from {CONTAINER} to {args.pg_host}", file=sys.stderr)
        return 1

    if not args.verify_only:
        print("=== 6. Register AtmoSync PostgreSQL & marts datasets ===")
        register_database_and_datasets(args.pg_host, env)
        print(f"=== 7. Configure read-only '{VIEWER_ROLE_NAME}' role ===")
        ensure_viewer_role(env)
        print(f"=== 8. Configure '{ANALYST_ROLE_NAME}' role ===")
        ensure_analyst_role(env)
    else:
        verify_payload = json.dumps(
            {
                "admin_username": (env.get("SUPERSET_ADMIN_USERNAME") or "").strip() or "admin",
                "role_name": VIEWER_ROLE_NAME,
                "analyst_role_name": ANALYST_ROLE_NAME,
                "required_perms": [list(p) for p in VIEWER_READ_ONLY_PERMISSIONS],
                "analyst_required_perms": [list(p) for p in (VIEWER_READ_ONLY_PERMISSIONS + ANALYST_EXTRA_PERMISSIONS)],
                "forbidden_perms": [list(p) for p in FORBIDDEN_VIEWER_PERMISSIONS],
                "tables": list(MARTS_TABLES),
            }
        )
        verify_code = textwrap.dedent(
            """
            import json, sys
            from sqlalchemy import text
            from superset.app import create_app

            cfg = json.load(sys.stdin)
            app = create_app()
            with app.app_context():
                from superset import db, security_manager as sm
                from superset.models.core import Database
                from superset.connectors.sqla.models import SqlaTable

                database = db.session.query(Database).filter_by(database_name="AtmoSync PostgreSQL").first()
                assert database is not None, "Missing AtmoSync PostgreSQL database"
                admin_user = app.appbuilder.sm.find_user(username=cfg["admin_username"])
                assert admin_user is not None, f"Missing admin user after restart: {cfg['admin_username']}"
                datasets = db.session.query(SqlaTable).filter_by(database_id=database.id, schema="marts").all()
                assert {d.table_name for d in datasets} == set(cfg["tables"]), "Unexpected registered marts dataset set"
                print("PERSISTED_ADMIN:", admin_user.username)
                print("PERSISTED_DATASETS:", sorted(d.table_name for d in datasets))
                with database.get_sqla_engine() as engine:
                    with engine.connect() as conn:
                        for tbl in sorted(d.table_name for d in datasets):
                            cnt = conn.execute(text(f"SELECT COUNT(*) FROM marts.{tbl}")).scalar_one()
                            print(f"VERIFY_SELECT_OK marts.{tbl}: {cnt} rows")

                viewer_role = sm.find_role(cfg["role_name"])
                assert viewer_role is not None, f"Missing role: {cfg['role_name']}"
                actual = {(p.permission.name, p.view_menu.name) for p in viewer_role.permissions if p.permission and p.view_menu}
                expected_base = {tuple(pair) for pair in cfg["required_perms"]}
                expected_datasources = {("datasource_access", ds.perm) for ds in datasets if ds.perm}
                assert len(expected_datasources) == len(cfg["tables"]), "Missing marts dataset perm string"

                missing_required = (expected_base | expected_datasources) - actual
                assert not missing_required, f"Missing required viewer permissions: {sorted(missing_required)}"

                for perm, view in cfg["forbidden_perms"]:
                    assert (perm, view) not in actual, f"Forbidden admin/write permission present on viewer role: {perm}::{view}"

                disallowed_prefixes = ("can_add", "can_edit", "can_delete", "can_save", "can_import", "can_duplicate")
                allowed_write = {("can_write", "DashboardFilterStateRestApi")}
                disallowed_views = {"Database", "SQLLab", "SavedQuery", "RoleModelView", "Row Level Security"}
                for perm, view in actual:
                    assert perm not in disallowed_prefixes, f"Disallowed mutating permission on viewer role: {perm}::{view}"
                    assert not (perm == "can_write" and (perm, view) not in allowed_write), f"Disallowed write permission: {perm}::{view}"
                    assert view not in disallowed_views, f"Disallowed admin/SQL view on viewer role: {perm}::{view}"
                    assert not (view == "UserDBModelView" and perm != "can_userinfo"), f"Disallowed user management perm: {perm}::{view}"
                    assert perm not in ("all_datasource_access", "all_database_access", "database_access", "schema_access"), (
                        f"Unrestricted database/datasource/schema permission on viewer role: {perm}::{view}"
                    )

                actual_datasources = {(perm, view) for perm, view in actual if perm == "datasource_access"}
                assert actual_datasources == expected_datasources, f"Unexpected datasource_access scope: {actual_datasources}"
                unexpected = actual - (expected_base | expected_datasources)
                assert not unexpected, f"Unexpected extra permissions on viewer role: {sorted(unexpected)}"

                print(f"VERIFY_ROLE_OK {viewer_role.name}: {len(actual)} permissions (strictly read-only)")

                analyst_role = sm.find_role(cfg["analyst_role_name"])
                assert analyst_role is not None, f"Missing role: {cfg['analyst_role_name']}"
                analyst_actual = {(p.permission.name, p.view_menu.name) for p in analyst_role.permissions if p.permission and p.view_menu}
                analyst_expected = {tuple(pair) for pair in cfg["analyst_required_perms"]} | expected_datasources | {("schema_access", f"[{database.database_name}].[marts]")}
                missing_analyst = analyst_expected - analyst_actual
                assert not missing_analyst, f"Missing required analyst permissions: {sorted(missing_analyst)}"
                for perm, view in (("can_write", "Database"), ("can_add", "UserDBModelView"), ("all_database_access", "all_database_access"), ("menu_access", "Security")):
                    assert (perm, view) not in analyst_actual, f"Disallowed admin permission on analyst role: {perm}::{view}"
                print(f"VERIFY_ROLE_OK {analyst_role.name}: {len(analyst_actual)} permissions (dataset/dashboard/SQL Lab scoped)")
            """
        )
        res = subprocess.run(
            ["docker", "exec", "-i", CONTAINER, "python", "-c", verify_code],
            input=verify_payload,
            text=True,
            check=False,
        )
        if res.returncode != 0:
            raise RuntimeError("Superset verification failed")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
