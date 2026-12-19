Chiffres détaillés données démographique :
https://www.insee.fr/fr/statistiques?taille=100&debut=0&theme=1&categorie=5

* Population 2025 : https://www.insee.fr/fr/statistiques/9178186
* Population 2023 : https://www.insee.fr/fr/statistiques/8680726
* Population 2022 : https://www.insee.fr/fr/statistiques/8290591
* Population 2021 : https://www.insee.fr/fr/statistiques/7739582
* Population 2020 : https://www.insee.fr/fr/statistiques/6683035
* Population 2019 : https://www.insee.fr/fr/statistiques/6011070
* Population 2018 : https://www.insee.fr/fr/statistiques/4989724
* Population 2017 : https://www.insee.fr/fr/statistiques/4265429
* Population 2016 : https://www.insee.fr/fr/statistiques/3677785
* Population 2015 : https://www.insee.fr/fr/statistiques/3545833

## Nouvelle année

Les populations de référence (anciennement populations légales) d'une année paraissent en décembre de l'année
suivante (celles de 2025 le 17/12/2026), dans les limites des communes au 1er janvier de l'année suivante. Jusqu'à 2023,
c'était deux ans après (celles de 2023 le 18/12/2025, dans les limites au 1er janvier 2025) : il n'y a pas de
populations 2024.

Elles se trouvent dans la liste des
[chiffres détaillés](https://www.insee.fr/fr/statistiques?taille=100&debut=0&theme=1&categorie=5), sous le titre
« Téléchargement du fichier d'ensemble des populations en <année> ». Sur cette page, télécharger le fichier csv de
« France hors Mayotte » (`ensemble.zip`), extraire ses fichiers dans `annees/<année>/`, puis ajouter le lien de la page
à la liste ci-dessus.

Créer ensuite `annees/<année>/config.py` avec `stated_in`, l'élément Wikidata de la publication « Populations de
référence <année> » (Q137545422 pour 2023), cité en source de chaque population.

## Utilisation

Nécessite Python 3.11.5 ou plus récent (WikibaseIntegrator 0.15).

```
python -m venv .venv
.venv\Scripts\python -m pip install -r requirements.txt
```

Créer un fichier `config.py` avec `user` et `password` (mot de passe de robot) et `year` (année du recensement), puis
lancer un script, par exemple `.venv\Scripts\python communes.py`.

Un script par niveau :

* `regions.py` : régions
* `departements.py` : départements (sauf Paris, mis à jour par `paris_lyon_marseille.py`)
* `arrondissements.py` : arrondissements
* `cantons.py` : cantons
* `communes.py` : communes
* `arrondissements_municipaux.py` : arrondissements municipaux de Paris, Lyon et Marseille
* `paris_lyon_marseille.py` : communes de Paris, Lyon et Marseille (somme de leurs arrondissements municipaux)

Un script interrompu reprend après le dernier code modifié, enregistré dans `annees/<année>/last_edited_<script>.txt`.

Options disponibles sur tous les scripts :

* `--dry-run` : n'écrit rien sur Wikidata, affiche seulement les modifications prévues. Se connecte avec les
  identifiants de `config.py` s'ils sont renseignés, sinon lit sans connexion.
* `--check-constraints` : affiche les violations de contraintes des déclarations de population après chaque
  modification.
* `--max-edits N` : s'arrête après N modifications, pour en vérifier quelques-unes avant de tout lancer. Le script
  reprend ensuite après la dernière.

Les modifications d'une exécution sont regroupées dans un lot [EditGroups](https://editgroups.toolforge.org/), dont le
lien est affiché au démarrage, pour pouvoir les vérifier ou les annuler en une fois.

## Vérification

`check_run.py` relit sur Wikidata les éléments modifiés par les lots EditGroups d'un script, en donnant tous les lots
d'un script exécuté plusieurs fois :

```
.venv\Scripts\python check_run.py communes 884a12c985db 49501588af7d
```

Chaque élément doit avoir une seule population à la date du recensement, sourcée par les Populations de référence de
l'année, égale à celle du CSV pour son code INSEE, au rang préféré avec la raison « valeur la plus récente », et aucune
autre population au rang préféré. Les éléments déjà à jour ne font pas partie des lots. `paris_lyon_marseille.py` n'est
pas pris en charge (trois éléments).
