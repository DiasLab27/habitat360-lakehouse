-- Environnement {env}. A executer avec un administrateur, apres azure.sh et la creation de cred_lakehouse_{env}.
CREATE EXTERNAL LOCATION IF NOT EXISTS ext_landing_{env}
  URL 'abfss://landing@{account}.dfs.core.windows.net/' WITH (STORAGE CREDENTIAL cred_lakehouse_{env});
CREATE EXTERNAL LOCATION IF NOT EXISTS ext_managed_{env}
  URL 'abfss://managed@{account}.dfs.core.windows.net/' WITH (STORAGE CREDENTIAL cred_lakehouse_{env});
CREATE EXTERNAL LOCATION IF NOT EXISTS ext_operational_{env}
  URL 'abfss://operational@{account}.dfs.core.windows.net/' WITH (STORAGE CREDENTIAL cred_lakehouse_{env});

-- Plateforme d'ingestion : fichiers recus, Bronze et checkpoints.
CREATE CATALOG IF NOT EXISTS main_{env} MANAGED LOCATION 'abfss://managed@{account}.dfs.core.windows.net/main_{env}';
CREATE SCHEMA IF NOT EXISTS main_{env}.landing;
CREATE SCHEMA IF NOT EXISTS main_{env}.bronze;
CREATE SCHEMA IF NOT EXISTS main_{env}.ops;
CREATE EXTERNAL VOLUME IF NOT EXISTS main_{env}.landing.input
  LOCATION 'abfss://landing@{account}.dfs.core.windows.net/input';
CREATE EXTERNAL VOLUME IF NOT EXISTS main_{env}.landing.arrivals
  LOCATION 'abfss://landing@{account}.dfs.core.windows.net/arrivals';
CREATE EXTERNAL VOLUME IF NOT EXISTS main_{env}.ops.state
  LOCATION 'abfss://operational@{account}.dfs.core.windows.net/state';
CREATE EXTERNAL VOLUME IF NOT EXISTS main_{env}.ops.manifests
  LOCATION 'abfss://operational@{account}.dfs.core.windows.net/manifests';
CREATE EXTERNAL VOLUME IF NOT EXISTS main_{env}.ops.contracts
  LOCATION 'abfss://operational@{account}.dfs.core.windows.net/contracts';

-- Habitat360 : la tache preflight cree silver, store, gold, knowledge et ops, et en devient proprietaire.
CREATE CATALOG IF NOT EXISTS habitat_{env}
  MANAGED LOCATION 'abfss://managed@{account}.dfs.core.windows.net/habitat_{env}';

GRANT USE CATALOG ON CATALOG main_{env} TO `{identity}`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA main_{env}.bronze TO `{identity}`;
GRANT USE SCHEMA, READ VOLUME, WRITE VOLUME ON SCHEMA main_{env}.landing TO `{identity}`;
GRANT USE SCHEMA, READ VOLUME, WRITE VOLUME ON SCHEMA main_{env}.ops TO `{identity}`;
GRANT USE CATALOG, CREATE SCHEMA ON CATALOG habitat_{env} TO `{identity}`;

-- Analystes : groupe de compte a creer avant. Les droits sur gold sont poses par la tache semantic.
GRANT USE CATALOG ON CATALOG habitat_{env} TO `habitat360_analysts`;
