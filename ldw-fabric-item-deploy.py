import os
import subprocess
from pathlib import Path

from azure.identity import ClientSecretCredential
from fabric_cicd import (
    FabricWorkspace,
    append_feature_flag,
    get_changed_items,
    publish_all_items,
)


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
            raise RuntimeError(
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

        publish_all_items(
            workspace,
            items_to_include=selected_items,
        )


if __name__ == "__main__":
    main()