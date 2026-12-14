import os
import subprocess
import json
from pathlib import Path
from simplepbi import token
from simplepbi.fabric import core
from simplepbi.fabric import warehouses

from azure.identity import ClientSecretCredential
from fabric_cicd._items import PublishError
from fabric_cicd import (
    FabricWorkspace,
    append_feature_flag,
    get_changed_items,
    publish_all_items,
)

t = token.Token(os.environ["AZURE_TENANT_ID"], os.environ["AZURE_CLIENT_ID"], None, None, os.environ["AZURE_CLIENT_SECRET"], use_service_principal=True)
dw =  warehouses.Warehouse(t.token)
ws = core.Workspaces(t.token)
long = core.LongRunningOperations(t.token)

def update_warehouse_definition(workspace, selected_items, workspace_name):    
    for item in selected_items:
        if item.endswith(".Warehouse"):
            item_name = item.rsplit(".", 1)[0]
            # Get workspace and warehouse id from name
            wp_list = ws.list_workspaces()
            wp_id = [w["id"] for w in wp_list["value"] if w["displayName"] == workspace_name][0]
            dw_list = dw.list_warehouses(wp_id)
            dw_id = [w["id"] for w in dw_list["value"] if w["displayName"] == item_name][0]
            print(f"Updating warehouse definition for {item} with ID {dw_id} in workspace {workspace_name} (ID {wp_id})")
            warehouse_item = workspace.repository_items["Warehouse"][item_name]
            partes = dw.build_warehouse_parts(str(warehouse_item.path), "sqlproj")
            print(f"Warehouse parts built.")
            res = dw.update_warehouse_definition(wp_id, dw_id, partes, "sqlproj")
            if "x-ms-operation-id" in res.headers:
                opid = res.headers["x-ms-operation-id"]
                status="Running"
                while status == "Running":
                    try:                    
                        ope = long.get_operation_state(opid)
                        status = json.loads(ope)["status"]                    
                    except Exception as e:
                        print("Error while checking operation status: ", e)
                        break
                model = long.get_operation_result(opid)
                print("Operation ", opid ," completed with status: ", status, "\nResult: ", model)
    

def main():
    items_directory = Path(os.environ["PATH_MEDALLION"]).resolve()
    if not items_directory.is_dir():
        raise FileNotFoundError(
            f"Fabric items directory not found: {items_directory}"
        )

    environment = os.environ["ENVIRONMENT"]
    workspace_name = os.environ["WORKSPACE"] + environment
    compare_ref = os.environ.get("GIT_COMPARE_REF", "HEAD~1")
    single_item_path = os.environ.get("SINGLE_ITEM_PATH")

    print(f"Fabric source folder: {items_directory}", flush=True)
    print(f"Target Fabric workspace: {workspace_name}", flush=True)

    if single_item_path:
        selected_items = [single_item_path]
    else:
        deleted_files = subprocess.check_output(
            [
                "git", "diff",
                "--no-renames",
                "--name-only",
                "--diff-filter=D",
                "-z",
                compare_ref,
                "HEAD",
                "--", ".",
            ],
            cwd=items_directory,
        )

        if deleted_files:
            print(
                f"Deletions or moves detected under {items_directory}. "
                "Use a reviewed deployment/deletion procedure."
            )

        selected_items = sorted(
            get_changed_items(
                repository_directory=items_directory,
                git_compare_ref=compare_ref,
            )
        )

    if not selected_items:
        print("No changed Fabric items; skipping deployment.")
        return

    print("Fabric item identifiers selected for deployment:", flush=True)
    for item in selected_items:
        print(f"  - {item}", flush=True)

    append_feature_flag("enable_experimental_features")
    append_feature_flag("enable_items_to_include")

    selected_types = sorted(
        {item.rsplit(".", 1)[1] for item in selected_items}
    )

    print(f"Selected Fabric items for deploy: {selected_items}", flush=True)

    with ClientSecretCredential(
        tenant_id=os.environ["AZURE_TENANT_ID"],
        client_id=os.environ["AZURE_CLIENT_ID"],
        client_secret=os.environ["AZURE_CLIENT_SECRET"],
    ) as credential:
        workspace = FabricWorkspace(
            workspace_name=workspace_name,
            environment=environment.lstrip("_"),
            repository_directory=str(items_directory),
            item_type_in_scope=selected_types,
            token_credential=credential,
        )

        publish_failure_count = 0
        try:
            publish_all_items(
                workspace,
                items_to_include=selected_items,
            )
        except PublishError as exc:
            publish_failure_count = len(exc.errors)
            for name, error in exc.errors:
                message = f"{name}: {error}"
                message = message.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
                print(
                    f"::warning::{message}",
                    flush=True,
                )

        total_items = len(selected_items)

    # Check if there is any warehouse item to update without a loop
    if "Warehouse" in selected_types:
        update_warehouse_definition(workspace, selected_items, workspace_name)

    if publish_failure_count >= total_items:
        raise RuntimeError(f"All {total_items} selected items failed to publish.")

if __name__ == "__main__":
    main()