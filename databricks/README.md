# Reproduction sur Databricks

L'intégration est préparée. Une démonstration dans un espace Databricks est nécessaire pour valider le bonus.

1. Importer le projet comme dossier de travail Databricks avec le répertoire `src/`. Importer `TelecomInsight_Databricks.py` comme notebook source.
2. Utiliser un calcul classique compatible Unity Catalog et Spark 4 avec MLlib, par exemple Databricks Runtime 17.3 LTS en mode Dedicated. Le compte doit disposer de la lecture et de l'écriture sur le volume choisi. [Databricks Runtime 17.3 LTS](https://docs.databricks.com/aws/en/release-notes/runtime/17.3lts) · [Volumes](https://docs.databricks.com/aws/en/volumes)
3. Charger le même `parc_internet.xlsx` dans `/Volumes/catalogue/schema/volume/dossier/source/`. Le dossier sous le volume est facultatif.
4. Exécuter les cellules d'installation et de création des paramètres. Renseigner `projet` avec le chemin Workspace qui contient `src/` et `dossier_volume` avec le chemin qui contient `source/`. Choisir un nom neuf dans `simulation` pour reprendre la démonstration depuis le premier trimestre.
5. Exécuter les cellules restantes. Les sorties Spark, le modèle et les checkpoints sont écrits sous `telecominsight/` dans le volume. Comparer le profil de qualité, le KPI du dernier trimestre, les deux micro-batches et les métriques avec les résultats locaux. Une relance avec le même nom de simulation doit conserver 36 lignes dans la sortie.
   
Le notebook utilise la session Spark du cluster. Il prépare le classeur sur le pilote, puis traite les données avec Spark SQL. Le flux lit les fichiers du volume avec un checkpoint et le modèle MLlib y est sauvegardé. Les fichiers Workspace hébergent le code. Les volumes hébergent les données et les sorties. [Fichiers et emplacements Databricks](https://docs.databricks.com/aws/en/files)

