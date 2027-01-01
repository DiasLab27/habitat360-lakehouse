# Vérifications

Faites le 1er janvier 2027 sur un poste de travail (Spark 4.1 et Delta 4.1, 4 cœurs). Ce fichier sépare ce qui est
prouvé de ce qui reste à prouver.

## Vérifié

| Contrôle | Résultat |
|---|---|
| Tests | 34 unitaires et 3 de bout en bout réussis, sur données synthétiques |
| Bundles | Conformes au schéma de la CLI 1.27 (structure seulement) |
| Contrats | Acceptés par le générateur de la plateforme d'ingestion, pour UAT et PROD (`--check`) |
| Collecte réelle | 1 078 724 lignes DVF, 2 120 347 DPE, 4 PDF. Empreintes DVF conformes, totaux DPE complets |
| Chaîne réelle | 94, puis les huit départements : tous les contrôles bloquants réussis |
| Publication | 437 492 mutations et 2 056 610 DPE valides, réconciliés entre les faits et l'agrégat |
| Second passage | Aucune révision |
| Retour arrière | Vues revenues à la publication précédente en 1 seconde |

Durées : collecte des DPE 25 min ; Silver 53 s et Gold 19 s pour la région.

Les tests de bout en bout couvrent aussi une livraison amputée, une panne au milieu de Gold, un écart inexpliqué et une
livraison écartée qui ne doit pas revenir.

## Comparaison avec les statistiques officielles

Prix moyens en €/m², maisons et appartements. Source officielle :
[statistiques DVF](https://www.data.gouv.fr/datasets/statistiques-dvf), moyennes mensuelles pondérées par les ventes.
2026 : premier semestre seulement pour les ventes.

| Année | Département | Ventes Habitat360 | Ventes officielles | Prix Habitat360 | Prix officiel | Écart | DPE valides | F ou G |
|---|---|---|---|---|---|---|---|---|
| 2024 | Paris | 24 950 | 25 962 | 10 072 | 9 858 | +2,2 % | 239 554 | 13,1 % |
| 2024 | Seine-et-Marne | 12 941 | 14 237 | 3 086 | 3 181 | −3,0 % | 70 866 | 6,2 % |
| 2024 | Yvelines | 12 359 | 13 261 | 4 251 | 4 287 | −0,8 % | 91 473 | 7,7 % |
| 2024 | Essonne | 11 391 | 11 991 | 3 266 | 3 300 | −1,0 % | 83 153 | 5,3 % |
| 2024 | Hauts-de-Seine | 14 663 | 16 429 | 6 780 | 6 785 | −0,1 % | 141 555 | 9,0 % |
| 2024 | Seine-Saint-Denis | 10 267 | 11 656 | 4 192 | 4 254 | −1,5 % | 102 768 | 7,3 % |
| 2024 | Val-de-Marne | 11 029 | 12 309 | 5 134 | 5 172 | −0,7 % | 96 156 | 8,1 % |
| 2024 | Val-d’Oise | 9 838 | 10 839 | 3 489 | 3 623 | −3,7 % | 71 222 | 6,2 % |
| 2025 | Paris | 29 363 | 30 358 | 10 220 | 10 042 | +1,8 % | 181 145 | 16,7 % |
| 2025 | Seine-et-Marne | 15 521 | 16 112 | 3 115 | 3 147 | −1,0 % | 49 309 | 8,7 % |
| 2025 | Yvelines | 14 947 | 15 408 | 4 221 | 4 241 | −0,5 % | 63 893 | 9,2 % |
| 2025 | Essonne | 13 140 | 13 496 | 3 262 | 3 279 | −0,5 % | 53 983 | 7,7 % |
| 2025 | Hauts-de-Seine | 18 081 | 19 161 | 6 805 | 6 805 | 0,0 % | 115 534 | 10,8 % |
| 2025 | Seine-Saint-Denis | 11 997 | 13 026 | 4 271 | 4 324 | −1,2 % | 87 060 | 9,5 % |
| 2025 | Val-de-Marne | 13 227 | 14 139 | 5 165 | 5 177 | −0,2 % | 76 641 | 10,5 % |
| 2025 | Val-d’Oise | 11 326 | 11 898 | 3 485 | 3 525 | −1,1 % | 56 039 | 7,0 % |
| 2026 | Paris | 14 269 | 14 691 | 10 261 | 10 119 | +1,4 % | 127 124 | 21,0 % |
| 2026 | Seine-et-Marne | 7 075 | 7 231 | 3 093 | 3 110 | −0,6 % | 38 289 | 10,1 % |
| 2026 | Yvelines | 6 811 | 6 909 | 4 187 | 4 214 | −0,6 % | 46 356 | 10,4 % |
| 2026 | Essonne | 5 765 | 5 860 | 3 230 | 3 241 | −0,4 % | 36 657 | 9,2 % |
| 2026 | Hauts-de-Seine | 8 581 | 8 824 | 6 775 | 6 752 | +0,3 % | 60 125 | 14,8 % |
| 2026 | Seine-Saint-Denis | 5 721 | 5 896 | 4 272 | 4 287 | −0,4 % | 81 448 | 8,1 % |
| 2026 | Val-de-Marne | 6 375 | 6 534 | 5 090 | 5 122 | −0,6 % | 49 650 | 12,8 % |
| 2026 | Val-d’Oise | 5 309 | 5 409 | 3 455 | 3 453 | 0,0 % | 36 610 | 10,3 % |

Habitat360 retient moins de ventes : il écarte notamment les logements vendus sur plan, les adjudications et les prix
hors bornes. Les écarts restants n'ont pas été décomposés. Le taux F ou G n'a pas été comparé à une référence.

## Défaut trouvé sur les vraies données

3 224 DPE valides portaient le code de Pierrefitte-sur-Seine (93059), commune fusionnée avec Saint-Denis. Ils étaient mis en
quarantaine. Le référentiel contient maintenant les anciens codes, et un test couvre ce cas.

## Pas encore vérifié

Rien n'a été exécuté sur Azure, Databricks ou GitHub. Restent à prouver :

- le déploiement des deux bundles et l'enchaînement avec le job d'ingestion ;
- la création des Metric Views (leurs formules ont été exécutées sur Spark, pas leur syntaxe Databricks) ;
- les droits des analystes, l'agent Genie, sa recette en français et en anglais, et la lecture des PDF ;
- OIDC et l'approbation dans GitHub ;
- les durées et les coûts réels ;
- la licence des données du SDES.
