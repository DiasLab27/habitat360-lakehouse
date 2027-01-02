# Décisions d'architecture

| # | Décision | Raison | Ce qui la ferait revoir |
|---|---|---|---|
| 1 | Réutiliser la plateforme d'ingestion pour Landing et Bronze | Déjà éprouvée ; seuls cinq contrats sont propres au projet | Abandon de la plateforme |
| 2 | Lakeflow Jobs et DQX plutôt que Lakeflow SDP | Bloquer une livraison entière avant publication, tester en local | Besoin de flux continu |
| 3 | Un seul identifiant de livraison DVF pour toutes les années | Les fichiers annuels peuvent porter des dates différentes | |
| 4 | Paris par arrondissement, sans le code 75056 | DVF et l'ADEME codent ainsi ; le code global rejetterait tout Paris | |
| 5 | Ramener les communes fusionnées à leur code actuel | L'ADEME garde l'ancien code : 3 224 DPE valides de Pierrefitte-sur-Seine, devenue Saint-Denis, auraient été écartés | |
| 6 | Contrôles par département, jamais seulement régionaux | Une perte dans un petit département disparaît dans la moyenne | |
| 7 | Tables `store` versionnées, vues `gold`, pointeur `ops.releases` | Bascule de toutes les tables en un ajout Delta, retour arrière sans recalcul | |
| 8 | Archiver l'original DVF | La DGFiP remplace tous ses fichiers à chaque mise à jour | |
| 9 | Comparer des agrégats, pas des mutations, entre deux livraisons | `id_mutation` n'est pas stable d'une livraison à l'autre | Identifiant stable à la source |
| 10 | Analystes limités aux Metric Views et à `mart_revision` | Les lignes de détail permettraient de reconstituer une vente | |
| 11 | Texte des documents dans une table, une ligne par page, sans index AI Search | L'ajout d'un volume à l'agent n'est pas proposé dans le workspace de DEV. 35 pages : une table suffit, tout reste dans le code et aucun endpoint n'est facturé en continu | Réponses ou citations insuffisantes à la recette |
| 12 | Pas d'agent séparé | Genie combine déjà SQL et documents en mode agent | Besoin d'outils ou de routage que Genie n'offre pas |
| 13 | IRIS reporté | Demande les coordonnées, multiplie les petits effectifs et le risque de réidentification | Un besoin confirmé au quartier. Les originaux archivés permettront de reprendre l'historique des ventes |
| 14 | Cluster classique d'un nœud (4 vCPU) | Tient dans le quota de 10 vCPU, même runtime que la plateforme | Quota ou durée. Serverless demanderait de retirer `.cache()` dans `dqx.py` |
| 15 | Genie interrogeable en français et en anglais, sur les mêmes Metric Views | Un public plus large, sans dupliquer les calculs ni les chiffres. Chaque langue doit réussir la recette séparément | Une troisième langue, ou un écart durable entre les deux |
| 16 | Un seul workspace pour DEV, UAT et PROD, séparés par catalogues, stockages et services principaux | Chaque workspace de plus coûte sa passerelle NAT en continu, même sans traitement | Application commerciale : mettre au moins PROD dans son propre workspace, car un administrateur voit ici les trois environnements |
