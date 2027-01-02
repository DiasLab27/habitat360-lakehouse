# Déploiement

Ordre : DEV sur le Val-de-Marne, puis UAT et PROD par GitHub Actions, puis extension à la région.
DEV est fait, y compris un essai sur les huit départements ; UAT et PROD restent à faire : voir [vérifications](verifications.md).

## 0. Prérequis

- Workspace Azure Databricks **Premium** en France Central, Unity Catalog actif, facturation rétablie.
- Quota de 4 vCPU Dsv3 libres, en plus de ceux du job d'ingestion.
- CLI Databricks 1.27, Azure CLI, uv, Java 17.
- Un groupe de compte `habitat360_analysts`.
- Le dépôt de la plateforme d'ingestion, à côté de celui-ci.

## 1. Publier le dépôt

Créez sur GitHub un dépôt vide nommé `habitat360-lakehouse`, sans README ni licence, puis :

```bash
git remote add origin https://github.com/DiasLab27/habitat360-lakehouse.git
git push -u origin main
```

Dans GitHub : protégez `main` et rendez obligatoires les contrôles `static` et `tests`.

## 2. Préparer un environnement (dev, puis uat, puis prod)

```bash
setup/render.sh dev <compte_de_stockage> <identite> https://<workspace> <email>
```

`<identite>` : votre adresse de connexion en DEV, l'identifiant d'application du service principal ailleurs. Les
fichiers sont écrits dans `build/<env>/`, rien n'est exécuté. Relisez-les, puis :

1. `bash build/<env>/azure.sh` **crée des ressources facturées**. Inutile en DEV si le stockage de la plateforme existe encore.
2. Créez l'identifiant de stockage avec la valeur affichée :
   `databricks storage-credentials create --json '{"name": "cred_lakehouse_<env>", "azure_managed_identity": {"access_connector_id": "<id>"}}'`
3. Exécutez `build/<env>/unity_catalog.sql` en administrateur. En DEV, gardez seulement les lignes `habitat_dev` si `main_dev` existe.
4. En UAT et PROD, autorisez le service principal à créer des clusters et des SQL Warehouses.

## 3. Déployer l'ingestion

```bash
cp build/<env>/ingestion_environment.yaml <ingestion_platform>/environments/habitat360_<env>.yaml
cd <ingestion_platform>
uv run python generate.py --environment environments/habitat360_<env>.yaml \
  --sources <ce_depot>/build/<env>/contracts --output generated/habitat360_<env>
cd generated/habitat360_<env> && databricks bundle plan -t <env> && databricks bundle deploy -t <env>
```

Habitat360 a son propre bundle, `habitat360_ingestion`. Ne réutilisez ni le nom `ingestion` ni le dossier
`generated/<env>` : Databricks supprimerait les autres jobs d'ingestion. Le plan doit afficher `0 to delete`.

Notez l'identifiant du job `habitat360_ingestion-habitat360` et donnez `CAN MANAGE RUN` dessus au service principal.

## 4. Premier run en DEV

En DEV, l'adresse du workspace vient de votre profil : ajoutez `--profile <profil>` à chaque commande `databricks`.

```bash
export BUNDLE_VAR_ingestion_job_id=<id> BUNDLE_VAR_notify=<email>
databricks bundle validate --strict -t dev && databricks bundle deploy -t dev
databricks bundle run documents -t dev
databricks bundle run habitat360 -t dev        # 94 par défaut
```

Terminé quand deux runs de suite sont verts, que `gold.mart_revision` est vide après le second et que les chiffres
du 94 correspondent à ceux de [vérifications](verifications.md).

## 5. Agent Genie

```bash
cd consumption && databricks bundle deploy -t dev && databricks bundle summary -t dev
cd .. && uv run h360 genie-eval --catalog habitat_dev --space-id <id> --warehouse-id <id>
```

**Documents.** Le job `documents` dépose les PDF dans le volume `knowledge.documents` et leur texte, page par page, dans la
table `knowledge.document_pages`. L'agent y cherche avec la fonction `knowledge.search_documents`. Rien n'est à ajouter à la
main. La recette vérifie que l'agent cite le bon fichier, en français et en anglais.

Deux questions portent sur toute la région. La recette les ignore, et le signale, tant que les huit départements ne sont
pas publiés.

La recette interroge l'agent en mode **Agent**, celui de l'interface. En mode **Chat**, une question sur les documents affiche
les extraits sans réponse rédigée.

## 6. Relier GitHub à Databricks

Un service principal par environnement, sans secret stocké :

```bash
databricks account service-principal-federation-policy create <id_numerique_du_sp> --json '{
  "oidc_policy": {
    "issuer": "https://token.actions.githubusercontent.com",
    "audiences": ["<id_du_compte_databricks>"],
    "subject": "repo:DiasLab27@<id_proprietaire>/habitat360-lakehouse@<id_depot>:environment:<env>"
  }
}'
```

Les deux identifiants numériques sont dans `https://api.github.com/repos/DiasLab27/habitat360-lakehouse` (`owner.id` et `id`).

Dans **Settings > Environments**, créez `uat` et `prod`. Sur `prod`, ajoutez un relecteur obligatoire.
Dans les deux, sous **Deployment branches and tags**, n'autorisez que les étiquettes `v*`.

| Variable | Valeur |
|---|---|
| `DATABRICKS_HOST` | Adresse du workspace |
| `DATABRICKS_CLIENT_ID` | Identifiant d'application du service principal |
| `INGESTION_JOB_ID` | Job `habitat360_ingestion-habitat360` de cet environnement |
| `NOTIFY_EMAIL` | Adresse d'alerte |
| `DEPARTEMENTS` | `94` au début, puis `75,92,93,94`, puis `idf` |
| `SCHEDULE` | `PAUSED`, puis `UNPAUSED` en prod après un premier run contrôlé |

## 7. Publier une version

Complétez les cibles `uat` et `prod` des deux `databricks.yml`, fusionnez, puis :

```bash
git tag v1.0.0 && git push origin v1.0.0
```

Tests, puis UAT (déploiement, run complet, recette Genie), puis votre approbation, puis PROD avec les mêmes étapes.

## 8. Avant de dire « en production »

- [ ] Un compte du groupe analystes lit `mv_real_estate` et reçoit un refus sur `store.fact_transactions`.
- [ ] Un run interrompu pendant `gold` laisse les chiffres précédents visibles.
- [ ] Un retour arrière a été fait en UAT.
- [ ] Une alerte d'échec est bien arrivée par e-mail.
- [ ] Le coût d'un run est relevé, et un budget Azure est posé.
