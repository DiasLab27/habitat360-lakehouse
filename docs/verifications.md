# Vérifications

Faites à partir du 1er janvier 2027, sur un poste de travail (Spark 4.1 et Delta 4.1, 4 cœurs) puis en DEV et en UAT.
Ce fichier sépare ce qui est prouvé de ce qui reste à prouver.

## Vérifié sur un poste de travail

| Contrôle | Résultat |
|---|---|
| Tests | 45 unitaires et 4 d'intégration réussis, sur données synthétiques |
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
| 2026 | Seine-et-Marne | 7 075 | 7 231 | 3 093 | 3 110 | −0,6 % | 38 289 | 10,0 % |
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

## DEV sur Azure Databricks

Exécuté les 1er et 2 janvier 2027, avec une machine Standard_D4s_v3 (4 vCPU, 16 Go) par job.

### Val-de-Marne

| Contrôle | Résultat |
|---|---|
| Déploiement | Trois bundles déployés (ingestion, données, restitution), sans suppression |
| Premier passage | 10 étapes réussies en 28 min, dont environ 14 min de démarrage des deux machines |
| Chiffres publiés | Ventes, prix moyens, DPE valides et part F ou G du 94 identiques au tableau ci-dessus |
| Second passage | 23 min, mêmes chiffres, aucune révision, aucun chargement en double |
| Contrôles qualité | Tous les contrôles bloquants réussis (21, puis 27). 3 avertissements : 152 surfaces et 5 consommations inhabituelles |
| Metric Views | Trois vues créées ; ventes et DPE lus avec `MEASURE()` |
| Droits | `habitat360_analysts` lit les Metric Views et `mart_revision`, aucun droit sur les lignes de détail |
| Documents | 4 PDF, 35 pages lisibles, recherche par mots-clés |
| Agent Genie | Recette passée deux fois : 7 réponses exactes sur 7 et 2 refus sur 2 par langue, toujours dans la langue de la question |

La recette Genie utilise le mode Agent, dont l'API est en bêta. Un essai précédent avait été interrompu par une coupure
réseau : le délai d'attente est maintenant de 180 s, et une question coupée est reposée une seule fois. Ces
questions ne garantissent pas la justesse de toutes les autres.

### Huit départements

Un passage, avec le paramètre `departements` à `idf` et sans redéploiement.

| Contrôle | Résultat |
|---|---|
| Passage | 10 étapes réussies en 60 min, sans nouvelle tentative |
| Collecte | 2 120 347 lignes DPE et 1 078 724 lignes DVF |
| Publication | 437 492 mutations et 2 056 610 DPE valides, comme sur le poste de travail |
| Chiffres publiés | Ventes, prix moyens, DPE valides et part F ou G identiques au tableau ci-dessus, pour les 8 départements et les 3 années |
| Val-de-Marne | Aucune révision par rapport à la publication précédente |
| Contrôles qualité | 55 contrôles bloquants réussis. 3 avertissements : 523 surfaces côté ventes, 5 744 surfaces et 78 consommations côté DPE |
| Agent Genie | Recette passée deux fois, avec deux questions régionales en plus : 9 réponses exactes sur 9 et 2 refus sur 2 par langue |

Durées : collecte des DPE 26 min, ingestion Bronze 15 min, Silver 7,5 min, Gold 1,5 min. La collecte dépend surtout du
serveur de l'ADEME.

### Coût

Machines : environ 0,30 € hors taxes par passage pour le 94 et 0,55 € pour les huit départements. Ce sont des estimations
faites à partir des durées et des prix publics, sans le moteur Photon, les disques ni le réseau.

## UAT, déployé par GitHub Actions

Version `v1.0.0-rc1`, le 2 janvier 2027, sur le Val-de-Marne, dans le même workspace que DEV.

| Contrôle | Résultat |
|---|---|
| Connexion | GitHub se connecte avec le service principal, sans secret Databricks. Une politique incorrecte a été refusée avant tout déploiement |
| Droits | Le service principal, sans être administrateur, crée ses tables, lance l'ingestion, crée le SQL Warehouse et l'agent |
| Séparation | Le compte utilisé en DEV n'a pas accès au catalogue `main_uat` |
| Documents | Job réussi en 13 min |
| Passage | 10 étapes réussies en 35 min, sans nouvelle tentative |
| Agent Genie | 7 réponses exactes sur 7 et 2 refus sur 2 par langue, avec les mêmes chiffres qu'en DEV. Les 2 questions régionales sont ignorées, comme prévu |
| PROD | Non lancée : le tiret de l'étiquette arrête la chaîne après UAT |

Deux essais ont suivi, le même jour :

| Essai | Résultat |
|---|---|
| Alerte | Job lancé avec un département inexistant (`99`) : refusé avant toute lecture de données, run marqué en échec, e-mail reçu |
| Nouvelle publication | Passage sur le 94 et le 95 en 30 min. Ventes éligibles des 2 départements, sur 3 ans, identiques au tableau de comparaison |
| Retour arrière | Retour à la première publication en 10 min, dont 8 de démarrage de la machine. Le Val-d'Oise n'apparaît plus |

Les deux publications utilisaient les mêmes livraisons DVF et DPE. Le rejet d'une livraison abandonnée reste donc vérifié
seulement par les tests automatiques.

## Pas encore vérifié

- PROD, et l'approbation dans GitHub ;
- l'accès réel d'un utilisateur du groupe des analystes ;
- les coûts réels, sur la facture Azure ;
- la licence des données du SDES.
