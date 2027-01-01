CREATE OR REPLACE VIEW {catalog}.gold.mv_real_estate WITH METRICS LANGUAGE YAML AS $$
version: 1.1
source: {catalog}.gold.fact_transactions
comment: "Ventes residentielles simples (un seul logement), annexes incluses dans le prix. NULL = moins de {seuil} ventes."
joins:
  - name: dim_territoire
    source: {catalog}.gold.dim_territoire
    'on': source.code_commune = dim_territoire.code_commune
dimensions:
  - name: departement
    expr: dim_territoire.nom_departement
    synonyms: ["department", "county"]
  - name: code_departement
    expr: dim_territoire.code_departement
    synonyms: ["department code"]
  - name: commune
    expr: dim_territoire.nom_commune
    synonyms: ["ville", "arrondissement", "city", "town", "municipality", "district"]
  - name: epci
    expr: dim_territoire.nom_epci
    synonyms: ["intercommunalite", "agglomeration", "intermunicipal area"]
  - name: ept
    expr: dim_territoire.nom_ept
    synonyms: ["etablissement public territorial"]
  - name: annee
    expr: source.annee
    synonyms: ["year"]
  - name: semestre
    expr: source.semestre
    synonyms: ["half year", "half"]
  - name: type_logement
    expr: source.type_logement
    synonyms: ["property type", "home type"]
measures:
  - name: nb_ventes_eligibles
    expr: COUNT(1) FILTER (WHERE source.eligible)
    synonyms: ["nombre de ventes", "number of sales", "home sales"]
  - name: taux_couverture
    expr: COUNT(1) FILTER (WHERE source.eligible) / NULLIF(COUNT(1), 0)
  - name: prix_m2_pondere
    expr: CASE WHEN COUNT(1) FILTER (WHERE source.eligible) >= {seuil} THEN SUM(source.valeur_fonciere) FILTER (WHERE source.eligible) / NULLIF(SUM(source.surface) FILTER (WHERE source.eligible), 0) END
  - name: prix_m2_median
    expr: CASE WHEN COUNT(1) FILTER (WHERE source.eligible) >= {seuil} THEN MEDIAN(source.prix_m2) FILTER (WHERE source.eligible) END
    synonyms: ["prix au m2", "prix median au metre carre", "median price per square metre", "price per sqm"]
$$
-- @@
CREATE OR REPLACE VIEW {catalog}.gold.mv_energy_performance WITH METRICS LANGUAGE YAML AS $$
version: 1.1
source: {catalog}.gold.fact_dpe
comment: "Diagnostics valides de l'ADEME, pas le parc total de logements. NULL = moins de {seuil} diagnostics."
joins:
  - name: dim_territoire
    source: {catalog}.gold.dim_territoire
    'on': source.code_commune = dim_territoire.code_commune
dimensions:
  - name: departement
    expr: dim_territoire.nom_departement
    synonyms: ["department", "county"]
  - name: code_departement
    expr: dim_territoire.code_departement
    synonyms: ["department code"]
  - name: commune
    expr: dim_territoire.nom_commune
    synonyms: ["ville", "arrondissement", "city", "town", "municipality", "district"]
  - name: epci
    expr: dim_territoire.nom_epci
    synonyms: ["intercommunalite", "agglomeration", "intermunicipal area"]
  - name: ept
    expr: dim_territoire.nom_ept
  - name: annee
    expr: source.annee
    synonyms: ["year"]
  - name: semestre
    expr: source.semestre
    synonyms: ["half year", "half"]
  - name: type_batiment
    expr: source.type_batiment
    synonyms: ["building type"]
  - name: origine
    expr: CASE WHEN source.derive_immeuble THEN 'deduit du DPE immeuble' ELSE 'visite du logement' END
    comment: "Un DPE d'immeuble est recopie sur chaque appartement : il pese lourd dans les communes de grands ensembles."
  - name: methode
    expr: source.methodology_id
  - name: classe
    expr: source.classe_observee
    synonyms: ["energy rating", "energy class", "EPC rating"]
measures:
  - name: nb_dpe_valides
    expr: COUNT(1)
    synonyms: ["nombre de diagnostics", "number of energy certificates", "EPC count"]
  - name: nb_dpe_fg
    expr: CASE WHEN COUNT(1) >= {seuil} THEN COUNT(1) FILTER (WHERE source.classe_observee IN ('F', 'G')) END
  - name: part_fg_observee
    expr: CASE WHEN COUNT(1) >= {seuil} THEN COUNT(1) FILTER (WHERE source.classe_observee IN ('F', 'G')) / NULLIF(COUNT(1), 0) END
    synonyms: ["passoires thermiques", "taux F G", "share rated F or G", "energy-inefficient homes"]
  - name: conso_ep_moyenne
    expr: CASE WHEN COUNT(1) >= {seuil} THEN AVG(source.conso_ep_m2) END
$$
-- @@
CREATE OR REPLACE VIEW {catalog}.gold.mv_territory_intelligence WITH METRICS LANGUAGE YAML AS $$
version: 1.1
source: {catalog}.gold.mart_commune_year
comment: "Ventes, diagnostics et parc INSEE par commune et annee, agreges separement avant jointure."
dimensions:
  - name: departement
    expr: source.nom_departement
    synonyms: ["department", "county"]
  - name: code_departement
    expr: source.code_departement
    synonyms: ["department code"]
  - name: commune
    expr: source.nom_commune
    synonyms: ["ville", "arrondissement", "city", "town", "municipality", "district"]
  - name: epci
    expr: source.nom_epci
    synonyms: ["intercommunalite", "agglomeration", "intermunicipal area"]
  - name: ept
    expr: source.nom_ept
  - name: annee
    expr: source.annee
    synonyms: ["year"]
  - name: ventes_annee_complete
    expr: source.ventes_annee_complete
    comment: "false = les ventes ne couvrent qu'une partie de l'annee"
measures:
  - name: ventes_eligibles
    expr: SUM(source.nb_ventes_eligibles)
    synonyms: ["number of sales"]
  - name: prix_m2_territoire
    expr: CASE WHEN SUM(source.nb_ventes_eligibles) >= {seuil} THEN SUM(source.valeur_eligible) / NULLIF(SUM(source.surface_eligible), 0) END
  - name: dpe_valides
    expr: SUM(source.nb_dpe_valides)
    synonyms: ["number of energy certificates"]
  - name: part_fg_territoire
    expr: CASE WHEN SUM(source.nb_dpe_valides) >= {seuil} THEN SUM(source.nb_dpe_fg) / NULLIF(SUM(source.nb_dpe_valides), 0) END
  - name: parc_logements
    expr: SUM(source.nb_logements) / NULLIF(COUNT(DISTINCT source.annee), 0)
    comment: "Logements au recensement INSEE, toutes categories"
    synonyms: ["housing stock", "number of homes", "dwellings"]
  - name: dpe_pour_100_logements
    expr: 100 * SUM(source.nb_dpe_valides) / NULLIF(SUM(source.nb_logements), 0)
    comment: "Diagnostics par an pour 100 logements : une densite, pas un taux de logements diagnostiques"
$$
