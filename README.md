# Mini Projet Big Data

Analyse du jeu de données Santa-2026 avec MapReduce (Hadoop Streaming, Python) et Spark (PySpark).

## Question

Pour chaque source du fichier `Santa-2026/sources.csv` (1000 puzzles), calculer :

- le nombre de puzzles
- le total des instructions
- la moyenne des instructions par puzzle

Le même traitement est réalisé avec MapReduce, puis avec Spark, et les deux résultats sont comparés.

## Structure du projet

```text
Santa-2026/          jeu de données (sources.csv, submission.csv)
mapreduce/           mapper.py et reducer.py
pyspark_part/        spark_analysis.py
tests/               tests du code original et leurs résultats
outputs/             résultats MapReduce et Spark
read-dataset.py      téléchargement du dataset depuis Kaggle
requirements.txt     dépendances Python
```

## Exécution

MapReduce, en local avec un pipe :

```bash
mkdir -p outputs/output_mapreduce
python3 mapreduce/mapper.py < Santa-2026/sources.csv | sort | python3 mapreduce/reducer.py > outputs/output_mapreduce/part-00000
```

Spark :

```bash
python3 pyspark_part/spark_analysis.py
```

Tests :

```bash
python3 tests/test_original.py
```

## Résultats

Les deux traitements donnent le même résultat après normalisation du format
(Spark écrit un en-tête et des moyennes comme `40.5`, MapReduce écrit `40.50`) :
1000 puzzles, 11 sources, 128491 instructions au total.

La source principale est `goodpjw2008 (DAG-LNS)` avec 562 puzzles,
85889 instructions et une moyenne de 152,83 instructions par puzzle.
La deuxième source, `alexchilton (Rudolph programs, CC0)`, compte 238 puzzles.
Ensemble, ces deux sources donnent 800 puzzles sur 1000.

Les résultats complets sont dans `outputs/output_mapreduce/` et `outputs/output_spark/`.
Les résultats des tests sont dans `tests/test_results.txt`.

## Point de vigilance

Le mapper utilise `csv.DictReader`, qui prend la première ligne comme en-tête.
Il fonctionne sur le fichier complet, mais dans un vrai cluster Hadoop le fichier
est coupé en morceaux et un seul morceau contient l'en-tête.
Les tests montrent que le mapper donne 0 ligne quand il reçoit des données
sans en-tête. Ce point doit être corrigé avant une exécution distribuée réelle
sur un fichier volumineux découpé en plusieurs splits.
