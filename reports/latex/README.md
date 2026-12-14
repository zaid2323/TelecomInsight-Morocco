# Rapport TelecomInsight Morocco

Le fichier principal est `main.tex`. La rédaction est répartie entre `frontmatter/` et `chapters/`. Les schémas TikZ restent éditables dans `figures/diagrams/`. Les graphiques statistiques ont été construits à partir des Parquet et des résultats d’évaluation produits par Spark. Les captures du dashboard proviennent des tests Chrome. Les captures du notebook reprennent les cellules exécutées et leurs sorties enregistrées. L’extrait du classeur est un rendu navigateur des valeurs lues dans la feuille originale.

La fiche publique du jeu de données figure dans la bibliographie. Les tentatives de capture de cette fiche n’ont pas fourni d’image exploitable. Le rapport documente la validation du pipeline local et présente le notebook Databricks comme une intégration préparée.

## Compiler

Dans Overleaf, importer l’archive ZIP comme nouveau projet, sélectionner `main.tex` comme document principal et utiliser pdfLaTeX. Le dossier des sources doit rester intact pour conserver les chemins relatifs.

Sous TeX Live, lancer les commandes depuis `reports/latex`.

```sh
pdflatex -halt-on-error main.tex
bibtex main
pdflatex -halt-on-error main.tex
pdflatex -halt-on-error main.tex
```

Le fichier obtenu localement s’appelle `main.pdf`. Le PDF livré porte le nom `Rapport_TelecomInsight_Morocco.pdf`.

## Informations de couverture

Compléter le nom de l’établissement, la ville et les noms des membres du groupe dans `frontmatter/page_de_garde.tex`. Si le logo officiel est disponible, l’ajouter sous `figures/logos/etablissement.pdf`. La couverture l’insérera automatiquement.

