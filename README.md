# Fabric CICD 

This repo shows an approach of how to use fabric-cicd microsoft official library in order to create actions that will identify changes on a branch and deploy them to a Workspace.

After publishing changed items with `fabric-cicd`, `ldw-fabric-item-deploy.py`
deploys the SQL definitions of selected Warehouses using SimplePBI 1.1.1.
It sends the complete SQL project from each selected Warehouse folder, not just
changed SQL files. Other Warehouses are left untouched. The existing service
principal is used for both publishing steps and must have permission to update
Warehouse definitions.

Asynchronous Warehouse updates are polled until completion, with a 30-minute
polling limit. Request errors and unsuccessful operations fail the deployment.
Review schema changes before deploying to production.
