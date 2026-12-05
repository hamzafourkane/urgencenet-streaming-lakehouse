# Rapport — UrgenceNet.ma, Jalon 1

## Partie 1 — Cluster et positionnement

### Architecture
Le Spark Master écoute sur le port 8080. Les Workers sont accessibles sur 8081 et 8082. Jupyter fonctionne sur 8888 et le cluster MinIO expose la console sur 9001. Le bucket lake est créé et Kafka contient le topic urgences avec trois partitions.

- **Driver** : programme principal PySpark ; construit les plans d'exécution et coordonne les tâches.
- **Executors** : processus workers exécutant les tâches et conservant les données mises en cache.
- **Cluster Manager** : Standalone Spark Master alloue les ressources aux applications.
- **SparkContext** : point d'entrée historique Spark Core pour créer des RDD et les soumettre au cluster.

### Limites de MapReduce corrigées par Spark
1. Les résultats intermédiaires MapReduce doivent souvent être écrits sur disque entre deux étapes, alors que Spark conserve les données en mémoire ou sur les partitions optimisées. Pour UrgenceNet, les statistiques prises en charge/délai peuvent être chaînées sans disque intermédiaire.
2. MapReduce est principalement orienté vers des traitements batch répétitifs ; Spark propose RDD, DataFrames, SQL et un moteur in-memory général, utile pour les analyses urgences, jointures et nettoyages en une même application.

#### Capture du Spark Master

![Spark Master avec les deux Workers actifs](captures/spark-master.png)

*Figure 1 : interface Spark Master affichant Spark 3.5.1, les deux Workers actifs, 4 cœurs disponibles et l’application `UrgenceNet-Partie3-SQL` terminée.*

## Partie 2 — Spark Core RDD

Résultats obtenus lors de l'exécution de `partie2_rdd.py` (50 000 lignes, temps mesuré : 81.452 s) :

| Ville | Prises en charge | Délai moyen (min) |
|---|---:|---:|
| Casablanca | 3133 | 70.30 |
| Marrakech | 3135 | 70.39 |
| Rabat | 3058 | 68.77 |
| Tanger | 3166 | 70.73 |

| Priorité | Nombre de passages |
|---:|---:|
| 1 | 876 |
| 2 | 2194 |
| 3 | 5128 |
| 4 | 3096 |
| 5 | 1200 |

| Rang | facility_id | Nombre de prises en charge |
|---:|---|---:|
| 1 | FAC-CASA-007 | 361 |
| 2 | FAC-MARR-010 | 356 |
| 3 | FAC-CASA-009 | 345 |
| 4 | FAC-TANG-003 | 338 |
| 5 | FAC-TANG-008 | 332 |

Joindre une capture de Spark UI montrant le DAG, les jobs et le nombre de stages.

`reduceByKey` provoque un shuffle : chaque partition doit transmettre les valeurs ayant la même clé aux partitions du réducteur. Le lineage enregistré dans `toDebugString()` permet de reconstruire les partitions perdues à partir des transformations précédentes ; Spark recompute donc plutôt que de récupérer une donnée intermédiaire inexistante.

Les opérations de `map`, `filter`, `reduceByKey`, `sortBy` sont des transformations lazy. `collect`, `count`, `take` et `takeOrdered` sont des actions.

## Partie 3 — SQL / DataFrames

### Résultats

#### Délai moyen par ville

| Ville | Prises en charge | Délai moyen (minutes) |
|---|---:|---:|
| Casablanca | 3133 | 70.30 |
| Marrakech | 3135 | 70.39 |
| Rabat | 3058 | 68.77 |
| Tanger | 3166 | 70.73 |

Les résultats sont identiques avec DataFrame et SQL.

#### Prises en charge par type et ville

| Ville | Type | Prises en charge | Délai moyen |
|---|---|---:|---:|
| Casablanca | CENTRE_SANTE | 614 | 67.28 |
| Casablanca | CHU | 582 | 70.12 |
| Casablanca | CLINIQUE | 969 | 71.36 |
| Casablanca | HOPITAL_REGIONAL | 968 | 71.28 |
| Marrakech | CENTRE_SANTE | 643 | 71.35 |
| Marrakech | CHU | 614 | 70.77 |
| Marrakech | CLINIQUE | 964 | 69.72 |
| Marrakech | HOPITAL_REGIONAL | 914 | 70.17 |
| Rabat | CENTRE_SANTE | 630 | 69.56 |
| Rabat | CHU | 619 | 69.60 |
| Rabat | CLINIQUE | 908 | 68.06 |
| Rabat | HOPITAL_REGIONAL | 901 | 68.36 |
| Tanger | CENTRE_SANTE | 661 | 70.94 |
| Tanger | CHU | 627 | 66.24 |
| Tanger | CLINIQUE | 952 | 72.04 |
| Tanger | HOPITAL_REGIONAL | 926 | 72.28 |

#### Bandes d'attente

| Bande | UDF | when/otherwise |
|---|---:|---:|
| court | 83 | 83 |
| moyen | 3009 | 3009 |
| long | 9400 | 9400 |

Après déduplication : 50 000 lignes avant, 49 040 après, soit 960 doublons supprimés.

### RDD, DataFrame et Dataset
- RDD : typage Python explicite à développer, faible optimisation automatique, programmation fonctionnelle.
- DataFrame : lignes typées par colonnes, schéma explicite, optimisé par Catalyst et moteur colonne Tungsten.
- Dataset : API fortement typée disponible principalement en Scala/Java ; le notebook PySpark utilise donc principalement RDD et DataFrame.

Mesurer les temps dans les scripts. Catalyst optimise les prédicats, élimine les colonnes inutiles et choisit une stratégie de jointure. Tungsten améliore la gestion mémoire et le code généré.

### UDF vs when/otherwise
`when/otherwise` est une expression Spark native ; Catalyst peut l'optimiser et l'exécuter dans le moteur JVM. Une UDF Python impose des conversions données Python/JVM et perd une partie de l'optimisation.

### Plan d'exécution
Conserver la sortie complète de `explain(True)`. Identifier :
- plan non résolu/logique,
- plan optimisé Catalyst,
- stratégie physique `BroadcastHashJoin` ou `SortMergeJoin`.

Pour une jointure sur un référentiel de 40 lignes, `BroadcastHashJoin` est souvent sélectionné si les paramètres Spark considèrent le côté référentiel assez petit.
