import os

# Importar módulos
from simplepbi import token
from simplepbi.fabric import core

# Cargar variables
TENANT_ID = os.environ["AZURE_TENANT_ID"]
power_bi_client_id = os.environ["AZURE_CLIENT_ID"]
power_bi_secret = os.environ["AZURE_CLIENT_SECRET"]
environment = os.environ["ENVIRONMENT"]
workspace_name = os.environ["WORKSPACE"] + environment
connection_id="8639dbdd-4cd2-45fc-83f5-dc5f13a1cdea"

def main():

    # Inicializar objetos a usar de la API
    t = token.Token(TENANT_ID, power_bi_client_id, None, None, power_bi_secret, use_service_principal=True)
    
    ws = core.Workspaces(t.token)
    gg = core.Git(t.token)

    lista = ws.list_workspaces()
    workspace_id = [ws_item["id"] for ws_item in lista["value"] if ws_item["displayName"] == workspace_name][0]

    # Hacemo conciente al script que vamos a usar esa conexión
    gg.update_my_git_credentials(workspace_id, connection_id)

    # Obtenemos el status de git que nos da información del SHA del commit que acabamos de ejecutar y el HEAD.
    statu = gg.get_git_status(workspace_id)

    # Definimos un accionar en caso de conflictos
    conflict_resolution = {"ConflictResolutionPolicy": "PreferRemote", "ConflictResolutionType": "Workspace"}

    # Ejecutamos el update
    gg.update_from_git(workspace_id, remoteCommitHash=statu["remoteCommitHash"], conflictResolution=conflict_resolution, workspaceHead=statu["workspaceHead"])


if __name__ == "__main__":
    main()