# <img src="strata/symbole.svg" width="38" alt=""> Strata

**Segmentation des clients en temps réel · Architecture Lambda**

Faculté des sciences et techniques de Tanger (FSTT) · Big Data · 2026–2027

Strata suit l’évolution des comportements d’achat dans une boutique de cosmétiques. Le système construit un profil par client à partir de l’historique, puis le met à jour à chaque micro-lot d’événements. Le tableau de bord permet de repérer un changement de segment et de retrouver les indicateurs qui l’accompagnent.

[Démarrage](#1-lancer-la-démonstration) · [Simulateur](#simuler-des-achats) · [Architecture](#3-du-fichier-source-au-tableau-de-bord) · [Résultats](#résultats-de-référence) · [Notebook](docs/Analyse.ipynb) · [Dépannage](#7-arrêt-et-reprise) · [Équipe](#8-organisation-du-projet)

## 1. Lancer la démonstration

Installer Docker Desktop avec les conteneurs Linux, ou Docker Engine avec Docker Compose v2.24 ou ultérieur. La première construction nécessite Internet. Pour traiter les cinq mois, prévoir environ 4 cœurs, 10 à 12 Gio de mémoire disponibles pour Docker et 20 Gio d’espace disque libre.

1. Démarrer Docker. Strata utilise ses propres volumes, séparés de ceux de l’ancienne version.
2. Extraire le ZIP. Ouvrir un terminal dans le dossier `Strata` contenant `docker-compose.yml`. Sous Windows, saisir `powershell` dans la barre d’adresse de ce dossier et appuyer sur Entrée.
3. Exécuter les commandes dans l’ordre.

```sh
docker compose version
docker compose config --quiet
docker compose build
docker compose up -d
docker compose port dashboard 8501
```

4. Ouvrir l’adresse affichée par la dernière commande en ajoutant `http://` devant. Si Docker affiche `127.0.0.1:8502`, ouvrir **[Strata sur le port 8502](http://127.0.0.1:8502)**. Docker choisit un port libre entre 8502 et 8510 sur la machine. Streamlit conserve le port 8501 dans le conteneur.

Sous PowerShell, cette commande ouvre directement l’adresse attribuée une fois le tableau de bord démarré.

```powershell
Start-Process ("http://" + (docker compose port dashboard 8501))
```

L’extrait est inclus dans [data/demo.zip](data/demo.zip). Aucun compte Kaggle n’est nécessaire pour la démonstration.

Pour suivre le démarrage, ouvrir un deuxième terminal dans le même dossier.

```sh
docker compose ps -a
docker compose logs -f batch
```

Le premier calcul peut prendre plusieurs minutes. Le message **Lot publié** confirme que les profils sont disponibles. Lors d’une reprise, **Lot déjà publié** indique que les volumes existants sont réutilisés. Les services `batch` et `topic` se terminent normalement avec le code 0. Utiliser `Ctrl+C` pour quitter le suivi des journaux.

> **Rejeu terminé ?** Laisser Docker Compose en marche et ouvrir **Simulateur**. Seul le producteur de fichier s’arrête. Kafka, Spark et le tableau de bord continuent de traiter les essais.

## 2. Suivre un client

### Simuler des achats

1. Ouvrir **Simulateur** et attendre le voyant **Spark actif**. Garder le sérum à **39,90 $** ou choisir un autre produit et ajuster son prix.
2. Cliquer sur **Créer un client**. Strata génère un identifiant et une session, puis envoie une première vue du produit à Kafka. Le prix affiché dans le journal est le prix de l’article. Seuls les achats contribuent au chiffre d’affaires.
3. Attendre **Intégré**. Sélectionner **Ajout**, puis **Envoyer l’événement**. Quand le profil est à jour, choisir **Achat** et **Simuler un achat** en conservant la session.
4. Choisir **Baume à lèvres** à **12,00 $**, sélectionner **Nouvelle session**, puis simuler un deuxième achat. Le formulaire revient ensuite sur **Continuer la session**.
5. Cliquer sur **Voir la fiche** pour vérifier les indicateurs, la fenêtre Spark et les éventuelles migrations.

| Étape | Articles achetés | Fréquence | Montant | Panier moyen |
|---|---:|---:|---:|---:|
| Vue et ajout du sérum | 0 | 0 | 0,00 $ | 0,00 $ |
| Achat du sérum | 1 | 1 | 39,90 $ | 39,90 $ |
| Achat du baume dans une nouvelle session | 2 | 2 | 51,90 $ | 25,95 $ |

Un second achat **dans la même session** donne une fréquence de 1 et un panier moyen de 51,90 $. Les actions **Vue**, **Ajout** et **Retrait** produisent aussi des événements. Le catalogue est fictif. Le prix accepté va de 0,01 à 99 999,99 USD, avec une virgule ou un point.

**Reprendre un client.** Dans **Profils clients**, rechercher l’identifiant puis choisir **Simuler pour ce client**. Cela fonctionne aussi pour un profil de l’historique. Après rechargement de la page, le profil est conservé dans MongoDB et une nouvelle session de test commence à sa sélection.

**Lire les confirmations.** Le journal affiche les six derniers essais du client à l’heure réelle d’envoi en UTC. **Reçu par Kafka** confirme la publication. **Intégré** confirme l’enregistrement du profil par Spark ou par la consolidation. Le tableau de bord se rafraîchit toutes les trois secondes. Le premier micro-lot peut prendre plus longtemps au démarrage de Spark. Un changement de segment dépend du modèle et des indicateurs du client.

Les simulations alimentent les totaux, les profils, les micro-lots et les migrations du jeu actif. Le compteur du rejeu reste limité aux lignes du fichier. Le bouton **Pause** agit uniquement sur ce fichier. Pour isoler une série d’essais, démarrer une [séance indépendante](#7-arrêt-et-reprise).

### Explorer le tableau de bord

| Vue | Manipulation | Ce que l’on observe |
|---|---|---|
| **Vue d’ensemble** | Sélectionner **Flux**, puis alterner entre **Clients** et **CA**. | Les derniers micro-lots Spark et la répartition actuelle des clients ou des ventes. Les vues **7 j** et **28 j** portent sur les journées closes avant le rejeu. |
| **Migrations** | Choisir un parcours ou filtrer par origine et destination. Cliquer sur une ligne. | Un changement de groupe ouvre la fiche du client concerné. Une première affectation ne compte pas comme une migration. |
| **Profils clients** | Rechercher un identifiant et comparer **Batch**, **Flux** et **Retenu**. | Les indicateurs historiques, les valeurs actualisées et la version utilisée pour les totaux. |
| **Modèle K-Means** | Passer de **Modèle actif** à **Historique complet**. | Les effectifs, les courbes d’inertie et de silhouette, ainsi que la stabilité pour chaque périmètre. |

Dans ces quatre vues, **Exporter** télécharge les données en CSV. Dans **Migrations**, il reprend toutes les lignes filtrées, y compris les pages suivantes.

Le débit cible initial est de 8 événements par seconde, soit environ 10 minutes de rejeu sur l’extrait. Le débit réel dépend des ressources et des confirmations Kafka. Pour une séance de 15 minutes, choisir **4 év/s** dès le démarrage. **Pause** suspend le producteur pendant que Spark traite les messages déjà envoyés. **Reprendre** continue au même point. Après la dernière émission, **Finalisation** reste affiché jusqu’à l’intégration de tous les événements.

## 3. Du fichier source au tableau de bord

Le jeu [eCommerce Events History in Cosmetics Shop](https://www.kaggle.com/datasets/mkechinov/ecommerce-events-history-in-cosmetics-shop), publié par Michael Kechinov à partir des données REES46, couvre cinq mois. La séparation chronologique évite d’inclure dans l’apprentissage les achats qui seront ensuite rejoués.

```mermaid
flowchart TD
    A["CSV · octobre 2019 à février 2020"] --> B["PySpark · nettoyage et dédoublonnage"]
    B --> C["HDFS · Parquet par jour"]
    C --> D["Jusqu’au 28 février · profils clients"]
    D --> E["Spark MLlib · K-Means"]
    E --> F["MongoDB · profil_batch"]
    C --> G["29 février · producteur Python"]
    G --> H["Kafka · events"]
    L --> S["Simulateur · producteur interactif"]
    S --> H
    S --> M
    H --> I["Spark Structured Streaming"]
    E -->|Modèle sauvegardé| I
    I --> J["MongoDB · profil_temps_reel"]
    F --> K["Fusion par client"]
    J --> K
    K --> L["Streamlit · Strata"]
    G --> M["Journal des événements confirmés"]
    M --> N["Recalcul périodique"]
    D --> N
    N --> F
```

**Couche batch.** PySpark vérifie les identifiants, les dates, les prix et les sessions. Il complète les marques et libellés de catégorie absents par « inconnu », supprime les doublons et écrit les données dans HDFS. Le lot construit les profils jusqu’au 28 février 2020 inclus, entraîne K-Means et sauvegarde le modèle.

**Couche temps réel.** Le producteur rejoue le 29 février par ordre chronologique. Kafka répartit les messages du topic `events` sur trois partitions avec `user_id` comme clé. Les événements d’un même client arrivent ainsi sur la même partition. Spark traite les événements par micro-lots, avec un déclenchement prévu toutes les 3 secondes. Les fenêtres de 30 minutes avancent par pas de 5 minutes. Un seuil de retard de 10 minutes, ou *watermark*, permet de fermer les fenêtres anciennes.

**Simulation.** Le [simulateur](strata/simulator.py) utilise un producteur Kafka indépendant dans Streamlit. Les deux producteurs attendent la confirmation du broker puis inscrivent les événements dans le même journal MongoDB. Une séquence atomique fournit les identifiants négatifs des essais. Les numéros positifs restent réservés aux lignes du fichier. Les clients synthétiques sont créés dans une plage distincte à partir de 900 000 000 001.

Le champ `event_time` suit le dernier instant rejoué, même en pause. Après la fin du fichier, il avance avec le temps écoulé jusqu’à 23 h 59 min 59 s UTC le 29 février 2020, puis reste à cette limite. Cela préserve la date de référence du RFM et évite qu’un essai daté d’aujourd’hui ne ferme les fenêtres du rejeu. Les envois continuent à cette limite avec des identifiants distincts. Le champ `envoi` utilise toujours l’heure réelle pour le journal et la latence.

L’identifiant unique de chaque événement évite de le compter plusieurs fois lorsque les fenêtres se recouvrent. Le segment provient du **profil cumulé** projeté vers le centroïde le plus proche. La fiche affiche aussi l’activité de la fenêtre récente.

**Couche de restitution.** Pour chaque client, la lecture compare les dates du dernier événement dans `profil_batch` et `profil_temps_reel`. La version la plus récente l’emporte. À date égale, le plus grand nombre d’événements intégrés départage les versions. En cas d’égalité complète, le batch est retenu. Le tableau de bord s’actualise toutes les 3 secondes.

**Réconciliation.** Toutes les heures par défaut, le service `correction` recalcule les profils concernés à partir de l’historique et du journal des événements confirmés. Il peut ainsi réintégrer les événements arrivés après la fermeture des fenêtres. Le recalcul inclut les simulations et conserve leur décompte séparé. Le modèle reste fixe pendant le rejeu et les essais.

## 4. Indicateurs et segmentation

Les dates sont en UTC et les montants en dollars américains. Une ligne d’achat représente un article. Une session peut en contenir plusieurs.

| Indicateur | Définition par client |
|---|---|
| Récence (R) | Jours depuis le dernier achat au 1er mars 2020. La valeur 153 identifie un client sans achat observé. |
| Fréquence (F) | Nombre de sessions distinctes comportant au moins un achat. |
| Montant (M) | Somme des prix des articles achetés, calculée en centimes. |
| Vues par achat | Nombre de vues divisé par le nombre d’articles achetés, avec un dénominateur minimal de 1. |
| Diversité | Nombre de catégories distinctes consultées ou achetées dont l’identifiant est connu. |
| Panier moyen | Montant divisé par la fréquence, ou 0 en l’absence d’achat. |
| Abandon | Part des sessions avec ajout au panier qui se terminent sans achat, ou 0 sans ajout. |

Le pipeline applique `log1p` (logarithme naturel de 1 + x) à cinq variables, en laissant la récence et l’abandon inchangés, puis centre et réduit les sept variables. Il compare **k de 2 à 7** sur un maximum de 30 000 profils sélectionnés de manière reproductible. Le score de sélection additionne la silhouette et le gain au coude, mesuré par l’écart entre la baisse d’inertie normalisée et une baisse linéaire. Le modèle retenu est ensuite réentraîné sur tous les profils historiques. Spark calcule la silhouette avec les distances euclidiennes au carré.

### Résultats de référence

Ces mesures portent sur le jeu source, avant tout essai interactif.

| Mesure | Extrait de démonstration | Cinq mois complets |
|---|---:|---:|
| Événements bruts | 151 069 | 20 692 840 |
| Événements après nettoyage | 141 056 | 19 579 533 |
| Profils avant rejeu | 8 326 | 1 628 585 |
| Événements réservés au 29 février | 4 860 | 128 256 |
| Segments retenus | 4 | 5 |
| Silhouette après réajustement | 0,7500 | 0,7979 |

L’extrait inclut les clients dont l’identifiant modulo 200 vaut 7 et les clients actifs pendant les deux premières heures du 29 février. Ce choix facilite l’observation des migrations en séance. Les proportions de l’extrait ne sont donc pas représentatives de toute la boutique.

Sur le jeu complet, **k = 2** obtient la meilleure silhouette sur l’échantillon, mais regroupe des comportements de navigation très différents. Le critère combiné retient **cinq segments**. Les visiteurs et explorateurs se distinguent par l’intensité de leur navigation. Les paniers en attente permettent d’étudier l’abandon. Les acheteurs occasionnels et réguliers se distinguent par la fréquence de leurs commandes.

L’indice de Rand ajusté de **0,9955** indique une forte concordance entre deux initialisations sur les mêmes 30 000 profils. La proportion élevée de visiteurs sans achat favorise la séparation géométrique. Pour évaluer l’intérêt commercial des groupes, il faudrait mesurer la conversion et la marge face à un groupe témoin.

## 5. Traiter les cinq mois

1. Arrêter la démo avec `docker compose --profile analyse down`.
2. Créer un fichier `.env` à côté de `docker-compose.yml` avec les paramètres suivants.

```dotenv
MODE=full
SPARK_MEMORY=5g
RATE=20
```

3. Exécuter `docker compose up -d`. Le lot télécharge l’archive Kaggle et vérifie son empreinte SHA-256. Si Kaggle demande une connexion, télécharger le ZIP d’origine depuis la source, le placer dans `data/full/kaggle.zip` sans le décompresser, puis relancer la commande.
4. Pour revenir à la démo, arrêter le mode complet avant de remplacer le contenu de `.env` par `MODE=demo`. Relancer les services. Les deux modes disposent de volumes séparés.

Le paramètre `RATE` fixe la cadence initiale lors de la création du jeu. Le paramètre `INTERVAL` règle en secondes l’attente entre deux consolidations, avec une valeur par défaut de 3 600.

## 6. Reproduire les analyses et vérifier les résultats

Le [notebook exécuté](docs/Analyse.ipynb) lit par défaut les [mesures des cinq mois](docs/mesures.json). Il peut être consulté directement dans le dépôt. Pour le réexécuter après le démarrage du projet, lancer JupyterLab.

```sh
docker compose --profile analyse up -d --no-deps notebook
docker compose logs notebook
```

Ouvrir l’URL locale du port 8888 avec le jeton affiché dans le terminal, puis ouvrir `Analyse.ipynb`. Pour examiner le jeu actif, exécuter `docker compose exec correction python -m strata.evaluate`, passer `EXECUTION_LOCALE` à `True` dans la première cellule de code et exécuter toutes les cellules.

L’évaluation hors ligne compare le début et la fin du 29 février sans envoyer de messages à Kafka. Sur les cinq mois, **1 057 des 8 613 clients déjà connus et actifs le 29 février** finissent la journée dans un autre segment. Le tableau de bord compte aussi les changements intermédiaires.

### Contrôles techniques

```sh
docker compose exec correction python -m unittest discover -s tests -v
docker compose exec namenode hdfs dfs -ls /strata
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic events
```

Les tests couvrent notamment le nettoyage, les indicateurs, la fusion, les migrations, la fenêtre glissante, la validation des prix, les sessions d’achat, la confirmation Kafka, la séparation des compteurs et la concordance avec le [modèle MLlib de référence](data/modele_reference.zip).

Pour vérifier la chaîne complète **après la fin du rejeu**, lancer le test suivant dans une séance de démonstration dédiée. Il crée un client et enregistre quatre événements réels dans Kafka, dont deux achats simulés totalisant 51,90 $. Il vérifie le profil dans MongoDB et le compteur du rejeu.

```sh
docker compose exec dashboard python tests/check_live.py
```

Pour contrôler la consolidation, mettre le rejeu en pause, terminer les essais, attendre que le compteur se stabilise et lancer la commande suivante en dehors d’un recalcul programmé.

```sh
docker compose exec correction python -m strata.reconcile
```

Le bas du tableau de bord indique les profils recalculés et les écarts de segment à nombre d’événements égal. Sur la démonstration de référence sans simulation, les 4 860 événements ont été intégrés. Le recalcul a confirmé les segments des 435 profils touchés. La latence affichée mesure le délai entre l’émission et l’écriture dans MongoDB sur les 20 derniers micro-lots renseignés. Le rafraîchissement de l’écran peut ajouter jusqu’à 3 secondes.

## 7. Arrêt et reprise

```sh
docker compose --profile analyse down
docker compose up -d
```

Ces commandes conservent les volumes et reprennent au dernier événement envoyé. Le producteur s’arrête à la fin du fichier. Pour une **nouvelle démonstration depuis le début**, utiliser un nom de projet inédit en mode démo.

```sh
docker compose --profile analyse down
docker compose -p strata-seance2 up -d
```

Conserver `-p strata-seance2` pour les commandes de cette séance, par exemple `docker compose -p strata-seance2 ps -a`. Chaque nouveau nom crée des volumes distincts.

| Symptôme | Vérification |
|---|---|
| Erreur de port sur une ancienne version | Remplacer le fichier `docker-compose.yml` par celui de cette archive dans le dossier existant, puis exécuter `docker compose up -d`. Les volumes sont conservés. |
| Tous les ports de 8502 à 8510 sont occupés | Ajouter `STRATA_PORT=8511` au fichier `.env` en choisissant un port disponible. Exécuter `docker compose up -d`, puis `docker compose port dashboard 8501`. |
| Page inaccessible | Consulter `docker compose logs --tail=50 batch dashboard`. Le tableau de bord attend la publication du lot. |
| Flux interrompu | Lire `docker compose logs --tail=50 streaming producer kafka` et vérifier la mémoire allouée à Docker. |
| Spark en attente ou événement en attente d’intégration | Consulter `docker compose logs --tail=60 streaming kafka dashboard`. Après la fin du rejeu, `producer` peut être arrêté avec le code 0. Vérifier le journal avant de renvoyer un achat. |
| Aucune migration | Observer le compteur et la cadence. Un événement peut laisser le client dans le même groupe. |

## 8. Organisation du projet

| Responsable | Périmètre | Démonstration de 15 minutes |
|---|---|---|
| Membre 1 | [Historique](strata/history.py), [batch](strata/batch.py), [producteur](strata/producer.py), [streaming](strata/stream.py) et [réconciliation](strata/reconcile.py) | **0–5 min** · Montrer HDFS, la séparation des dates, les partitions Kafka et le rejeu. |
| Membre 2 | [K-Means](strata/model.py), [validation](strata/evaluate.py) et [notebook](docs/Analyse.ipynb) | **5–10 min** · Expliquer les variables, le choix de k, la silhouette et la stabilité. |
| Membre 3 | [MongoDB](strata/store.py), [fusion et indicateurs](strata/dashboard.py), [Streamlit](strata/app.py), [simulateur](strata/simulator.py) et [interface](strata/interface.js) | **10–15 min** · Créer un client, simuler deux achats, comparer les profils et présenter les limites. |

L’équipe partage l’intégration Git, la revue des modifications et les tests. Le [fichier Compose](docker-compose.yml) définit les services et les volumes. Le [Dockerfile applicatif](Dockerfile) installe Java, Python, PySpark et les connecteurs Kafka. Le [Dockerfile HDFS](Dockerfile.hdfs) prépare Hadoop pour le NameNode et le DataNode. Docker Compose organise leur démarrage avec Kafka, MongoDB, les traitements Spark et Streamlit.

**Limites.** Cette installation locale repose sur un seul nœud de stockage et un seul broker. Lambda permet de vérifier les résultats du flux par un calcul indépendant sur l’historique, mais exige de maintenir deux traitements cohérents. Une architecture Kappa simplifierait cette logique en rejouant un journal durable à travers un seul traitement. Elle nécessiterait une rétention suffisante et une capacité de rejeu adaptée au volume historique.
