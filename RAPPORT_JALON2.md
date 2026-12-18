# Rapport — UrgenceNet.ma, Jalon 2

## Partie 4 — Structured Streaming depuis Kafka

### Mise en place

Le script `work/partie4_streaming.py` lit le topic `urgences` (3 partitions) avec `spark.readStream.format("kafka")` et convertit la colonne binaire `value` en colonnes typées avec `from_json` et le schéma explicite de la Partie 3 (`event_time` lu en chaîne puis converti en `event_ts` avec `to_timestamp`). Les métadonnées Kafka (`partition`, `offset`, `timestamp`) sont conservées pour la traçabilité.

Le flux est alimenté par `producer.py --mode kafka --rate 20` : 20 événements par seconde, environ 5 % d'événements publiés en retard (1 à 15 minutes de temps-événement, tablette de triage hors réseau) et environ 2 % de doublons (même `visit_id`, même `status`).

Cinq requêtes tournent en parallèle dans la même application :

| Requête | Traitement | Sink | Mode de sortie |
|---|---|---|---|
| `raw_console` | flux brut typé | console | `append` |
| `bronze_raw` | flux brut + métadonnées Kafka | JSON dans `lake/bronze/urgences_raw/`, checkpoint `lake/checkpoints/partie4/bronze_raw` | `append` |
| `triage_counts` | `TRIAGED` groupés par `city`, `priority` | console | `complete` |
| `windowed_wm` | watermark 10 min, fenêtre de 5 min par ville | console | `update` |
| `late_monitor` | journalise les événements arrivés sous le watermark | `foreachBatch` | — |

Un `StreamingQueryListener` affiche pour chaque micro-batch de `windowed_wm` le `max_event_time`, le watermark et la métrique Spark `numRowsDroppedByWatermark`.

Résultats : micro-batches successifs toutes les 10 secondes (capture `captures/partie4_console_extrait.txt`), table `city × priority` mise à jour à chaque batch en mode `complete`, et fichiers JSON dans `lake/bronze/urgences_raw/` (champs `null` conservés via `ignoreNullFields=false`, pour une copie fidèle du message Kafka).

### Watermark : que devient un événement arrivé avec 15 minutes de retard ?

Le watermark vaut `max(event_time) observé − 10 minutes`. Il est calculé à la fin de chaque micro-batch et appliqué au batch suivant. Extrait de nos logs :

```
[WATERMARK] batch=9 lignes_entrée=200 max_event_time=2026-12-17T19:31:46.000Z watermark=2026-12-17T19:20:07.000Z lignes_ignorées_par_watermark=0
[WATERMARK] batch=10 lignes_entrée=200 max_event_time=2026-12-17T19:33:28.000Z watermark=2026-12-17T19:21:46.000Z lignes_ignorées_par_watermark=1
[LATE-DROPPED] batch=10 visit=VIS-L0000467 status=ARRIVED city=Tanger event_time=2026-12-17 19:14:10 watermark=2026-12-17 19:16:48 retard≈15.9 min (kafka p0/o827) -> ignoré par l'agrégation fenêtrée
```

(Le run de test utilise `--speed 10` : 15 minutes de temps-événement passent en 90 secondes réelles. Le `batch` de `[LATE-DROPPED]` est celui de la requête `late_monitor`, qui compare avec le dernier watermark connu de `windowed_wm` au moment de son propre batch.)

L'événement `ARRIVED` du passage `VIS-L0000467` porte `event_time = 19:14:10`, mais il n'arrive dans Kafka qu'environ 16 minutes de temps-événement plus tard, après des événements datés de 19:30. Le watermark de la requête fenêtrée est alors entre 19:16:48 et 19:21:46 : l'événement est **plus ancien que le watermark**. Sa fenêtre [19:10, 19:15) est considérée comme close et son état a été supprimé. Spark **ignore** donc cette ligne pour l'agrégation fenêtrée, comme le montre `lignes_ignorées_par_watermark=1` (métrique `numRowsDroppedByWatermark`) au batch 10 de `windowed_wm`. À l'inverse, un événement de 5 à 10 minutes de retard reste au-dessus du watermark et met encore à jour sa fenêtre (lignes `[LATE-ACCEPTED]`).

Deux remarques :
- l'événement n'est pas perdu pour le Data Lake : la requête `bronze_raw` n'a pas de watermark et l'écrit dans la couche Bronze. Seule l'agrégation fenêtrée le rejette ;
- le watermark garantit que les données plus récentes que `max − 10 min` sont prises en compte. Pour les données plus anciennes, le rejet n'est pas garanti au batch près : c'est un seuil de nettoyage d'état, pas un filtre exact. Le choix de 10 minutes est un compromis entre exactitude (garder les retardataires) et mémoire (taille de l'état).

### Modèle source → transformation → sink (table infinie)

Structured Streaming traite un flux comme une **table infinie** à laquelle chaque nouveau message Kafka ajoute une ligne. La requête s'écrit comme une requête batch sur cette table (`select`, `filter`, `groupBy`…). À chaque déclenchement, le moteur exécute la requête de façon **incrémentale** sur les nouvelles lignes seulement, met à jour l'état (agrégats, fenêtres) et écrit la **table résultat** vers le sink. La **source** (Kafka) est rejouable grâce aux offsets ; le **checkpoint** mémorise les offsets traités et l'état, ce qui permet la reprise.

### Micro-batch vs traitement continu

- `trigger(processingTime="10 seconds")` (**micro-batch**, utilisé ici) : toutes les 10 s, Spark lit la plage d'offsets disponible et l'exécute comme un petit job batch. La latence est de l'ordre de la seconde. Toutes les opérations sont supportées (agrégations, fenêtres, watermark, jointures, `dropDuplicates`) et la garantie peut être exactly-once.
- `trigger(continuous="1 second")` (**traitement continu**, expérimental) : des tâches longues lisent et traitent chaque enregistrement dès son arrivée, avec un checkpoint asynchrone toutes les secondes. La latence est de l'ordre de la milliseconde, mais seules les projections et sélections (`map`, `filter`) sont supportées, sans agrégation ni fenêtre, et la garantie est at-least-once. Il ne convient donc pas aux KPI de ce projet.

### Modes de sortie

| Mode | Ce qui est écrit à chaque batch | Usage dans le projet |
|---|---|---|
| `append` | uniquement les nouvelles lignes, jamais modifiées ensuite. Avec agrégation, il faut un watermark : une fenêtre n'est émise qu'une fois close. | flux brut console, Bronze JSON |
| `update` | uniquement les lignes de la table résultat modifiées depuis le batch précédent | fenêtres avec watermark (`windowed_wm`) |
| `complete` | toute la table résultat, réécrite à chaque batch (agrégations uniquement ; l'état n'est jamais purgé) | comptage `city × priority` |

## Partie 5 — Pipeline de production Spark-Kafka

### Mise en place

Le script `work/partie5_pipeline.py` lance quatre requêtes, chacune avec son propre checkpoint sous `lake/checkpoints/partie5/` :

| Requête | Traitement | Sink |
|---|---|---|
| `silver_clean` | nettoyage, dédoublonnage, enrichissement | Parquet `lake/silver/urgences_clean/`, partitionné par `city` et `event_date` |
| `gold_tumbling` | fenêtre tumbling de 10 min par établissement : nombre de passages (`ARRIVED`) et délai d'attente moyen (`CARE_STARTED`) | Delta `lake/gold/kpi_facility_10min/` |
| `gold_sliding` | fenêtre de 10 min glissant toutes les 5 min : taux de priorités 1 et 2 parmi les `TRIAGED` | Delta `lake/gold/kpi_priority_sliding/` |
| `gold_sessions` | `session_window` par `desk_id`, inactivité de 5 min : durée d'activité du poste de triage | Delta `lake/gold/triage_desk_sessions/` |

- **Dédoublonnage** : nous utilisons `dropDuplicatesWithinWatermark(["visit_id", "status"])`, la variante de `dropDuplicates` introduite par Spark 3.5. Avec `dropDuplicates(["visit_id", "status"])`, la colonne `event_ts` ne fait pas partie de la clé : le watermark ne peut pas purger l'état, qui grossit sans limite. La variante oublie chaque clé une fois le watermark dépassé.
- **Enrichissement** : jointure stream-static avec `facilities.json` (40 lignes, diffusées par broadcast) et colonne `wait_band` calculée avec `when/otherwise`.
- **Durée de session** : `session_window` se termine 5 minutes après le dernier triage. `duree_session_min` inclut donc ces 5 minutes d'inactivité.

### Résultats Gold

La table `kpi_facility_10min` contient 355 lignes réparties sur 9 fenêtres de 10 minutes (données synthétiques) :

| Groupe hospitalier | Passages | Délai d'attente moyen (min) |
|---|---:|---:|
| GHT-Atlantique | 869 | 31,59 |
| GHT-Nord | 1841 | 31,29 |
| GHT-Sud | 957 | 31,92 |

GHT-Nord reçoit le plus de passages car il regroupe 20 établissements (Rabat et Tanger), contre 10 pour chacun des deux autres. En mode `append`, une fenêtre n'est écrite qu'une fois le watermark passé : les dernières minutes du flux ne figurent pas encore dans Gold.

`DESCRIBE HISTORY` affiche 8 versions (0 à 7), toutes `STREAMING UPDATE` avec le même `queryId` : chaque micro-batch est une transaction Delta, et les versions 6 et 7, écrites après le redémarrage, prolongent le même historique (`captures/partie5_gold_describe_history.txt`).

**Contrôle croisé Gold / Silver.** Nous avons recalculé en batch les mêmes indicateurs à partir de Silver : 353 lignes sur 355 sont identiques. Les 2 autres diffèrent d'un seul événement chacune (`VIS-L0001762` et `VIS-L0000550`). Ces deux événements en retard ont été écartés par `silver_clean` mais acceptés par `gold_tumbling` : chaque requête a ses propres micro-batches, donc son propre watermark à un instant donné.

### Offsets, consumer groups et reprise après arrêt

Nous avons arrêté le pipeline pendant que le producteur continuait, puis nous l'avons relancé. L'arrêt prévu de 2 minutes a été prolongé par une panne de Docker Desktop : la reprise s'est donc faite après un arrêt de plusieurs heures et un redémarrage des conteneurs.

| | Avant l'arrêt | Après la reprise |
|---|---:|---:|
| Dernier batch commité | 9 | 11 |
| Offsets du checkpoint (p0 / p1 / p2) | 2733 / 2795 / 2896 | 3867 / 3842 / 3793 |
| Messages Kafka traités | 8 424 | 11 502 |
| Lignes Silver | 8 237 | 11 266 |
| Doublons (`partition`, `offset`) dans Silver | 0 | 0 |
| Doublons (`visit_id`, `status`) dans Silver | 0 | 0 |

À la relance, `silver_clean` garde le même `id` et reprend au batch 10 avec 3 078 lignes, soit exactement les messages en attente (11 502 − 8 424).

Le script `work/partie5_verify.py` justifie chaque message Kafka absent de Silver : 11 502 = 11 266 lignes Silver + 232 doublons supprimés + 4 événements en retard. Pour ces 4 derniers, `event_time` est bien antérieur au watermark du batch qui les a lus. **Aucune perte inexpliquée, aucun doublon** (`captures/partie5_reprise_offsets.txt`).

**Comparaison avec `kafka-consumer-groups.sh --describe`.** Structured Streaming ne commite pas ses offsets dans Kafka : la référence est le dossier `checkpoints/.../offsets`. Pour rendre le lag visible, notre pipeline recopie après chaque batch les offsets traités dans le groupe `urgencenet-partie5-silver`. `CURRENT-OFFSET` est alors identique au checkpoint, et le lag passe de 3 078 pendant l'arrêt à 0 après la reprise. Ce groupe sert uniquement à l'observation : Spark ne le lit jamais pour reprendre.

### Garantie exactly-once

1. **Source rejouable** : Kafka conserve les messages, et une plage d'offsets peut être relue à l'identique.
2. **Checkpoint** : Spark écrit la plage du batch N dans `offsets/N` avant de le traiter, puis `commits/N` après l'écriture. Si une panne survient entre les deux, le batch N est rejoué avec les mêmes offsets et l'état sauvegardé.
3. **Sink idempotent ou transactionnel** : le rejeu ne doit pas écrire deux fois.
   - Parquet : le journal `_spark_metadata` liste les fichiers valides de chaque batch. Il faut lire la table avec Spark pour en tenir compte.
   - Delta natif : chaque transaction enregistre l'identifiant de la requête et le numéro de batch ; un batch déjà commité est ignoré.
   - `foreachBatch` est seulement at-least-once. Les options Delta `txnAppId` et `txnVersion` rendent nos écritures idempotentes.

Un **sink console** n'offre pas cette garantie : il n'a ni transaction ni mémoire des batches affichés. Un batch rejoué est affiché une seconde fois, et rien n'est conservé.

**Limites.** La garantie couvre le trajet de Kafka aux tables. Les événements plus anciens que le watermark sont volontairement écartés de Silver et Gold. Notre test valide un arrêt propre entre deux batches, pas une coupure au milieu d'une écriture.

## Partie 6 — Analyse de graphes avec GraphX et GraphFrames

### Données utilisées

L'historique des Parties 2 et 3 ne convient pas à une analyse de transferts : la destination y est tirée au hasard et le patient transféré n'arrive jamais à destination. Nous avons donc généré un historique dédié, au même format (`work/partie6_0_generate_history.py`, graine fixe) : 50 000 événements, 12 255 passages, 676 transferts. Le patient transféré y ouvre un nouveau passage à destination. Des anomalies sont injectées volontairement et consignées dans `partie6_ground_truth.json`, ce qui permet de mesurer la qualité des règles d'alerte.

Après suppression de 980 doublons, la couche Silver dédiée (`lake/silver/urgences_history_graph/`) contient 49 020 événements.

### Modèle du graphe

| Sommet | Identifiant | Nombre |
|---|---|---:|
| Patient | `PAT-000336` | 6 444 |
| Établissement | `FAC-MARR-003` | 40 |
| Service (propre à chaque établissement) | `D-FAC-MARR-003-Cardiologie` | 200 |

| Arête | Sens | Source | Nombre |
|---|---|---|---:|
| `ADMITTED_AT` | patient → établissement | `ARRIVED` | 12 255 |
| `TREATED_IN` | patient → service | `CARE_STARTED` | 12 255 |
| `HAS_DEPARTMENT` | établissement → service | services observés | 200 |
| `TRANSFERRED_TO` | établissement → établissement | `TRANSFERRED` | 670 |

Les préfixes `PAT-`, `FAC-` et `D-` évitent toute collision d'identifiants (contrôle : 0). Le groupe d'un patient est celui de sa première admission ; celui d'une arête est le groupe de l'établissement concerné (l'origine pour un transfert).

**Cohérence des données**, contrôlée avant la construction du graphe : 6 transferts sur 676 sont exclus, 3 vers un établissement inexistant et 3 d'un établissement vers lui-même. Ils sont conservés dans `data_quality/`.

### Transferts entre groupes

| Groupe d'origine | Internes | Vers un CHU d'un autre groupe (autorisé) | Vers un non-CHU d'un autre groupe (interdit) |
|---|---:|---:|---:|
| GHT-Atlantique | 154 | 26 | 5 |
| GHT-Nord | 249 | 33 | 4 |
| GHT-Sud | 181 | 17 | 1 |

### GraphFrames : motifs et degrés

- **Chaînes A → B → C** d'un même patient en moins de 72 h : 43.
- **Boucles A → B → A** d'un même patient en moins de 72 h : 22.
- **Patients admis dans plusieurs établissements** : 3 475. Ce nombre élevé vient surtout du générateur, qui choisit un établissement au hasard à chaque nouveau passage.
- **Degré très élevé** (plus de 1,5 écart-type au-dessus de la moyenne du groupe) : cinq CHU et la Clinique Internationale (`FAC-MARR-003`) reçoivent beaucoup ; l'Hôpital Universitaire Mohammed V (`FAC-RABA-002`) envoie beaucoup.

### GraphX : composantes connexes et PageRank

Chaque sommet reçoit un `VertexId` de type Long, égal à son rang dans l'ordre alphabétique des identifiants. Les calculs portent sur les transferts internes de chaque groupe, avec le nombre de transferts comme poids.

| Groupe | Composantes | Premier PageRank | Deuxième | Troisième |
|---|---:|---|---|---|
| GHT-Atlantique | 1 | CHU Ibn Rochd (2,22) | CHU Casablanca Nord (2,03) | Hôpital 20 Août (1,29) |
| GHT-Nord | 1 | CHU Tanger-Tétouan (2,84) | CHU Cheikh Zaid (2,48) | CHU Ibn Sina (2,47) |
| GHT-Sud | 1 | **Clinique Internationale (2,13)** | CHU Harouchi (1,77) | CHU Mohammed VI Marrakech (1,58) |

Le `pageRank` de GraphX ignore le poids des arêtes. Nous avons donc écrit une version pondérée avec `aggregateMessages`. Contrôle : sur le multigraphe (une arête par transfert), le `pageRank` natif donne le même résultat, avec un écart maximal de l'ordre de 10⁻¹⁵.

![Transferts internes du GHT-Sud](captures/partie6_graphe_GHT-Sud.png)

*Figure 2 : dans le GHT-Sud, une clinique reçoit plus de transferts que chacun des deux CHU.*

Le PageRank décrit une **position dans le réseau**, pas la qualité d'un établissement. Un CHU est central parce que c'est son rôle. La position de la clinique mérite une vérification, mais elle ne prouve aucun dysfonctionnement.

### Comparaison GraphX / GraphFrames

Les degrés entrants et sortants et les composantes connexes sont **identiques pour les 40 établissements**. Relancer toute la chaîne depuis la génération des données redonne exactement les mêmes métriques et les mêmes alertes.

| | GraphFrames | GraphX |
|---|---|---|
| Langage et structure | PySpark, DataFrames | Scala, RDD |
| Identifiants | chaînes | `Long`, table de correspondance à gérer |
| Points forts | motifs avec `find()`, code court, filtres SQL | algorithmes itératifs, `aggregateMessages` pour écrire les siens |
| Degrés (s, par groupe) | 0,4 à 1,1 | 0,2 à 0,35 |
| Composantes connexes (s, par groupe) | 25,6 à 38,6 | 0,4 à 1,4 |

L'écart sur les composantes vient en bonne partie des checkpoints que GraphFrames écrit dans MinIO pendant le calcul. Ces temps proviennent de deux exécutions, sur un très petit graphe et avec un partitionnement différent (8 partitions de shuffle contre 2 partitions RDD) : ils ne permettent pas de conclure pour un grand volume.

### Règles d'alerte et pertinence

| Règle | Seuil | Anomalies injectées | Alertes | Correctes | À tort | Manquées |
|---|---|---:|---:|---:|---:|---:|
| R1 : transferts répétés d'un patient | ≥ 4 | 6 | 4 | 4 | 0 | 2 |
| R2 : concentration des transferts reçus | ≥ 20 % du groupe | 1 | 3 | 1 | 2 | 0 |
| R3 : boucle A → B → A | ≥ 1 en 72 h | 11 | 22 | 8 | 14 | 3 |
| R4 : entre groupes vers un non-CHU | ≥ 1 | 10 | 10 | 10 | 0 | 0 |

- **R1** manque deux patients à 3 transferts : le seuil de 4 est trop haut pour eux.
- **R2** signale aussi deux CHU du GHT-Atlantique, dont le rôle est justement de recevoir. Un seuil propre à chaque type d'établissement serait plus juste. Le GHT-Nord compte deux fois plus d'établissements : un même seuil y est plus difficile à atteindre.
- **R3** est la moins précise. Ses 14 alertes à tort sont toutes des retours normaux vers l'hôpital d'origine après un passage au CHU. Elle manque aussi les 3 boucles longues A → B → C → A, que ce motif ne couvre pas.
- **R4** est exacte, car elle traduit directement une règle du réseau.

La liste motivée des cas se trouve dans `lake/gold/graph_analysis/anomalies/`.

### Versions et lancement

Spark 3.5.1, Scala 2.12.18, GraphX 3.5.1 (inclus dans Spark) et GraphFrames `0.8.3-spark3.5-s_2.12`. Le suffixe doit correspondre aux versions de Spark et de Scala. GraphFrames est ajouté avec `--packages` depuis le dépôt `repos.spark-packages.org`, et son API Python requiert `numpy`. Le code GraphX est lancé avec `spark-shell -i partie6_3_graphx.scala`. Les commandes sont dans le `README.md`.

### Limites

- Les données sont synthétiques et les anomalies ont été conçues par nous : les scores des règles seraient différents sur des données réelles.
- L'analyse par groupe ignore les transferts entre groupes. La colonne `pagerank_reseau` les prend en compte sur l'ensemble du réseau.
- Avec une seule composante connexe par groupe, cet indicateur ne distingue pas les établissements ici.
