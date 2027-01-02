CREATE OR REPLACE FUNCTION {catalog}.knowledge.search_documents(
  mots STRING COMMENT 'Deux a six mots-cles en francais, separes par des espaces, meme si la question est en anglais')
RETURNS TABLE (document STRING, page INT, extrait STRING, score DOUBLE)
COMMENT 'Cherche dans les documents officiels (notice, questions frequentes et conditions DVF, note du SDES sur les DPE). Renvoie les 5 extraits les plus pertinents, avec le fichier et la page a citer.'
RETURN
  WITH extraits AS (
    SELECT document, page, debut, substring(texte, debut, 700) AS extrait,
           lower(concat(document, ' ', substring(texte, debut, 700))) AS cible
    FROM {catalog}.knowledge.document_pages LATERAL VIEW explode(sequence(1, length(texte), 500)) AS debut
  ),
  cherches AS (
    SELECT DISTINCT regexp_replace(mot, '(?<=.{4})s$', '') AS mot
    FROM (SELECT explode(split(lower(search_documents.mots), '[^a-zà-ÿ0-9]+')) AS mot) WHERE length(mot) > 2
  ),
  trouves AS (
    SELECT document, page, debut, extrait, mot,
           (length(cible) - length(replace(cible, mot, ''))) / length(mot) AS nombre,
           count(*) OVER (PARTITION BY mot) AS frequence
    FROM extraits CROSS JOIN cherches WHERE contains(cible, mot)
  )
  -- Un mot rare compte plus qu'un mot present partout ; sa repetition compte un peu.
  SELECT document, page, extrait,
         round(sum(ln(1 + (SELECT count(*) FROM extraits) / frequence) * (1 + ln(nombre))), 2) AS score
  FROM trouves GROUP BY document, page, debut, extrait
  ORDER BY score DESC, document, page LIMIT 5
