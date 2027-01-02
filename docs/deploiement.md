# Déploiement

Ordre : DEV sur le Val-de-Marne, puis UAT et PROD par GitHub Actions, puis extension à la région.
DEV est fait, y compris un essai sur les huit départements. UAT est fait sur le 94. PROD reste à faire : voir [vérifications](verifications.md).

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

Les trois environnements partagent un seul workspace (décision 16). Chacun a son stockage, ses deux catalogues et, en UAT et
PROD, son service principal. Le quota de 10 vCPU permet un seul passage à la fois.

```bash
setup/render.sh dev <compte_de_stockage> <identite> https://<workspace> <email>
```

`<identite>` : votre adresse de connexion en DEV, l'identifiant d'application du service principal ailleurs. Les
fichiers sont écrits dans `build/<env>/`, rien n'est exécuté. Relisez-les, puis :

1. `bash build/<env>/azure.sh` **crée des ressources facturées**. Inutile en DEV si le stockage de la plateforme existe encore.
2. Créez l'identifiant de stockage avec la valeur affichée :
   `databricks storage-credentials create --json '{"name": "cred_lakehouse_<env>", "azure_managed_identity": {"access_connector_id": "<id>"}}'`
3. Exécutez `build/<env>/unity_catalog.sql` en administrateur. En DEV, gardez seulement les lignes `habitat_dev` si `main_dev` existe.
4. En UAT et PROD, ajoutez le service principal au workspace et autorisez-le à créer des clusters et des SQL Warehouses.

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

En UAT et PROD, le job s'exécute avec le service principal. Pour déployer, il vous faut le rôle **User** sur lui
(console du compte, onglet **Permissions**) ; le rôle **Manager** ne suffit pas. Donnez-lui ensuite `CAN READ` sur le dossier du bundle, affiché par `databricks bundle summary -t <env>`.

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
    "audiences": ["https://<workspace>/oidc/v1/token"],
    "subject": "repo:DiasLab27@<id_proprietaire>/habitat360-lakehouse@<id_depot>:environment:<env>"
  }
}'
```

Les deux identifiants numériques sont dans `https://api.github.com/repos/DiasLab27/habitat360-lakehouse` (`owner.id` et `id`).
L'audience est celle qu'annonce `https://<workspace>/.well-known/databricks-config`.

La politique se crée aussi dans la console du compte : **Service principals**, **Credentials & secrets**, **Federation
policies**. Relisez alors le champ **Subject** : sans les deux numéros, la connexion échoue avec `TOKEN_SUBJECT_INVALID`.

Dans **Settings > Environments**, créez `uat` et `prod`. Sur `prod`, ajoutez un relecteur obligatoire.
Dans les deux, sous **Deployment branches and tags**, n'autorisez que les étiquettes `v*`.

Le dépôt est public, donc les journaux GitHub Actions aussi. GitHub y masque les secrets, pas les variables.

| Nom | Type | Valeur |
|---|---|---|
| `DATABRICKS_HOST` | Secret | Adresse du workspace, `https://` compris |
| `DATABRICKS_CLIENT_ID` | Secret | Identifiant d'application du service principal |
| `NOTIFY_EMAIL` | Secret | Adresse d'alerte |
| `INGESTION_JOB_ID` | Variable | Job `habitat360_ingestion-habitat360` de cet environnement |
| `DEPARTEMENTS` | Variable | `94` au début, puis `75,92,93,94`, puis `idf` |
| `SCHEDULE` | Variable | `PAUSED`, puis `UNPAUSED` en prod après un premier run contrôlé |

Le déploiement s'arrête avant de toucher à Databricks si l'une des quatre premières valeurs manque.

Le relecteur obligatoire demande un dépôt public, ou GitHub Enterprise pour un dépôt privé.

## 7. Publier une version

Commencez par une version d'essai. Un tiret dans l'étiquette arrête la chaîne après UAT :

```bash
git tag v1.0.0-rc1 && git push origin v1.0.0-rc1
```

Puis, quand UAT est verte et que PROD est préparée :

```bash
git tag v1.0.0 && git push origin v1.0.0
```

Tests, puis UAT (déploiement, run complet, recette Genie), puis votre approbation, puis PROD avec les mêmes étapes.

## 8. Avant de dire « en production »

- [ ] Un compte du groupe analystes lit `mv_real_estate` et reçoit un refus sur `store.fact_transactions`.
- [ ] Un run interrompu pendant `gold` laisse les chiffres précédents visibles.
- [x] Un retour arrière a été fait en UAT.
- [x] Une alerte d'échec est bien arrivée par e-mail (UAT).
- [ ] Le coût d'un run est relevé, et un budget Azure est posé.
