# GitHub GraphQL Collector

Service de collecte GitHub fonctionnant en continu dans Docker. Récupère les repositories publics ayant au moins 1000 stars, collecte leur historique de commits, puis surveille en continu leurs évolutions. Toutes les données sont stockées dans PostgreSQL.

---

## Architecture

```
GitHub GraphQL API
        ↓
Docker container
        ↓
  Python Collector
  ├── main.py              — orchestrateur
  ├── config.py            — variables d'environnement
  ├── database/
  │   ├── connection.py    — connexion PostgreSQL
  │   └── schema.py        — bootstrap DDL + fallback validation
  ├── github/
  │   ├── client.py        — client GraphQL (retry, rate limit)
  │   ├── queries.py       — requêtes GraphQL centralisées
  ├── monitoring/
  │   └── rate_limit.py    — monitoring consommation API
  └── services/
      ├── historical.py    — collecte historique initiale
      └── watcher.py       — surveillance continue
        ↓
    PostgreSQL
    ├── schema github
    │   ├── repositories
    │   ├── commits
    │   └── repository_snapshots
    └── schema monitoring
        └── rate_limit_usage
```

---

## Prérequis

- Docker Desktop
- Token GitHub avec scope `public_repo` (lecture seule)

### Créer un token GitHub

1. Aller sur [github.com/settings/tokens](https://github.com/settings/tokens)
2. Cliquer sur **Generate new token (classic)**
3. Cocher uniquement `public_repo`
4. Copier le token généré

---

## Configuration

```bash
cp .env.example .env
```

Renseigner le token dans `.env` :

```
GITHUB_TOKEN=ghp_xxxxxxxxxxxxxxxxxxxx

POSTGRES_HOST=postgres
POSTGRES_PORT=5432
POSTGRES_DB=github_data
POSTGRES_USER=postgres
POSTGRES_PASSWORD=postgres

PAGE_SIZE=100
MAX_REPOSITORIES=0        # 0 = pas de limite
POLL_INTERVAL_SECONDS=300
LOG_LEVEL=INFO
```

---

## Lancement Docker

```bash
docker compose up --build
```

Le système va alors :
1. Démarrer PostgreSQL
2. Vérifier d'abord que la base est prête (schemas/tables + droits runtime collector)
3. Si la vérification échoue, tenter le bootstrap des schemas/tables (DDL), puis revalider
4. Démarrer la collecte historique
5. Passer automatiquement en mode surveillance

Pour lancer en arrière-plan :

```bash
docker compose up --build -d
docker compose logs -f collector
docker inspect --format '{{.State.Health.Status}}' github_collector
```

Le collector écrit toutes les 15 secondes un heartbeat local avec sa phase
courante. Le healthcheck Docker vérifie que ce heartbeat a moins de 60 secondes,
que le processus indiqué est vivant et que PostgreSQL expose les schémas
`github` et `monitoring`. Le statut passe successivement par `starting`,
`healthy` ou `unhealthy`.

L'emplacement et les intervalles peuvent être adaptés avec
`HEARTBEAT_FILE`, `HEARTBEAT_INTERVAL_SECONDS` et
`HEALTHCHECK_MAX_AGE_SECONDS`.

Pour arrêter proprement :

```bash
docker compose stop
```

---

## Collecte historique

Au premier démarrage, le collector parcourt des intervalles de stars pour contourner la limite GitHub de 1000 résultats par requête :

```
stars:1000..1999  →  paginer jusqu'à 1000 repos
stars:2000..2999  →  paginer jusqu'à 1000 repos
...
stars:50000..99999
stars:100000..499999
stars:>=500000
```

Pour chaque repository, l'historique complet de commits est collecté du plus ancien au plus récent.

**Idempotence** : si le container redémarre, les repositories et commits déjà collectés sont ignorés (`ON CONFLICT DO NOTHING` sur la clé `(repository_id, sha)`).

---

## Mode surveillance (WATCH)

Après la collecte historique, le collector entre dans une boucle de surveillance :

```
attendre POLL_INTERVAL_SECONDS
        ↓
pour chaque repository connu
        ↓
dernier commit GitHub == last_seen_commit_sha ?
   non → snapshot de l'ancien état → récupérer commits manquants → update repositories
   oui → pas d'action
```

Seuls les commits **nouveaux** sont récupérés (collection incrémentale).

---

## Structure PostgreSQL

### `github.repositories`

État courant connu de chaque repository.

| Colonne | Description |
|---|---|
| `id` | ID GitHub (stable) |
| `full_name` | owner/name |
| `stars`, `forks` | métriques courantes |
| `last_seen_commit_sha` | dernier commit collecté |
| `last_checked_at` | dernière vérification |

### `github.repository_snapshots`

Historique des états précédents. Lorsqu'un repository change, le watcher enregistre d'abord l'ancien état dans cette table, puis met à jour `github.repositories` avec l'état courant.

### `monitoring.rate_limit_usage`

Consommation de l'API GitHub GraphQL, enregistrée à chaque requête.

---

## Monitoring du rate limit

Le collector analyse chaque réponse GraphQL :
- enregistre la consommation dans `monitoring.rate_limit_usage`
- si `remaining < 100`, attend automatiquement jusqu'au reset

---

## Commandes utiles

```sql
-- Nombre de repositories collectés
SELECT COUNT(*) FROM github.repositories;

-- Top 10 repositories par stars
SELECT full_name, stars, forks, language
FROM github.repositories
ORDER BY stars DESC
LIMIT 10;

-- Les 20 dépôts avec les mises à jour les plus récentes
SELECT full_name, updated_at
FROM  github.repositories 
ORDER BY updated_at DESC
LIMIT 20;

-- Évolution d'un repository
SELECT snapshot_at, stars, forks
FROM github.repository_snapshots
WHERE repository_id = 'R_...'
ORDER BY snapshot_at;

-- Consommation API récente
SELECT * FROM monitoring.rate_limit_usage
ORDER BY timestamp DESC
LIMIT 20;

-- Consommation par heure
SELECT date_trunc('hour', timestamp) AS heure,
       COUNT(*) AS requetes,
       SUM(cost) AS cout_total,
       MIN(remaining) AS remaining_min
FROM monitoring.rate_limit_usage
GROUP BY 1
ORDER BY 1 DESC;

-- Opérations les plus coûteuses
SELECT operation_name,
       COUNT(*) AS appels,
       AVG(cost)::numeric(5,2) AS cout_moyen,
       SUM(cost) AS cout_total
FROM monitoring.rate_limit_usage
GROUP BY operation_name
ORDER BY cout_total DESC;
```

Se connecter à PostgreSQL :

```bash
docker exec -it github_postgres psql -U postgres -d github_data
```

---

## Tests

```bash
pip install pytest pytest-mock
cd tests
pytest -v
```

---

## Redémarrage après arrêt brutal

Le collector reprend automatiquement là où il s'était arrêté :
- les repositories déjà collectés sont mis à jour (UPSERT)
- les commits déjà insérés sont ignorés (`ON CONFLICT DO NOTHING`)
- la surveillance repart depuis le dernier `last_seen_commit_sha` stocké en base

---

## Profils GitHub (demandes saisies par un administrateur)

Un administrateur saisit un compte GitHub sur le site ; l'API de l'analyseur enregistre une demande dans `profiles.requests`
(statut `pending`). Le collecteur n'a pas d'API : un thread de fond (`services/profiles.py`) interroge cette table toutes les
`PROFILE_POLL_SECONDS` secondes, prend la plus ancienne demande (`FOR UPDATE SKIP LOCKED`, jamais deux fois la même) et :

1. lit le compte en **une** requête GraphQL (`QUERY_USER_PROFILE`, ~1 point) : repos mis en favori (`starred`), possédés hors forks
   (`owned`) et suivis (`watching`), avec les mêmes champs que la recherche, donc les mêmes `id` que ceux déjà stockés ;
2. retient au plus `max_repos` repos **distincts** (valeur recopiée dans la demande, 50 par défaut côté analyseur), en alternant les
   types de lien pour qu'aucun ne monopolise le plafond ;
3. écrit **uniquement les repos nouveaux** dans `github.repositories`, puis leur README et leurs stats comme la collecte historique
   (les repos déjà suivis, au-dessus de 100 étoiles, ne sont pas touchés) ;
4. remplace d'un bloc `profiles.profiles` et `profiles.profile_repos` (une transaction), puis passe la demande en `done`,
   ou en `failed` avec un message (compte introuvable, erreur GitHub...).

L'encodeur vectorise ensuite ces repos tout seul (il traite tout dépôt nouveau). Au redémarrage du collecteur, une demande restée
`running` est remise en `pending`. Si le schéma `profiles` n'existe pas encore (GitRepoSetup pas à jour), le collecteur le signale
une fois dans les logs et continue normalement.

| Variable | Défaut | Rôle |
|---|---|---|
| `PROFILE_ENABLED` | `1` | `0` désactive le traitement des profils |
| `PROFILE_POLL_SECONDS` | `20` | intervalle de lecture de la file (minimum 5) |
| `PROFILE_RELATIONS` | `starred,owned,watching` | liens récupérés (retirer un mot pour l'ignorer) |

### Rafraîchissement automatique des profils

Un profil déjà synchronisé n'est plus figé : quand la boucle du thread n'a plus de demande à traiter, elle vérifie (au plus toutes les
`PROFILE_REFRESH_CHECK_SECONDS` secondes) les profils dont la dernière synchronisation date de plus de `PROFILE_REFRESH_DAYS` jours et
crée pour chacun une demande `pending` (`requested_by = 'auto-refresh'`, même `max_repos` que sa dernière demande). Elle suit ensuite
le chemin des demandes manuelles : repos nouveaux collectés, liens remplacés en bloc, `synced_at` mis à jour. Garde-fous :

- au plus `PROFILE_REFRESH_BATCH` demandes créées par vérification, les plus anciennes d'abord : le quota GitHub utilisé reste borné
  (~1 point par profil + README/stats des seuls repos nouveaux) ;
- jamais de doublon : un profil qui a déjà une demande `pending`/`running` est ignoré (index unique), les demandes manuelles passent avant ;
- un profil demandé depuis moins de 24 h n'est pas redemandé (un échec ne boucle pas) ;
- un compte que GitHub a déclaré introuvable n'est plus relancé automatiquement (seule une demande manuelle le refait).

| Variable | Défaut | Rôle |
|---|---|---|
| `PROFILE_REFRESH_DAYS` | `7` | âge à partir duquel un profil est rafraîchi ; `0` désactive le rafraîchissement automatique |
| `PROFILE_REFRESH_BATCH` | `5` | demandes créées au maximum par vérification |
| `PROFILE_REFRESH_CHECK_SECONDS` | `600` | intervalle entre deux vérifications (minimum 30) |

Essai à blanc (lit GitHub, n'écrit **rien** en base) pour vérifier un compte :

```bash
docker exec -it github_collector python -m services.profiles <login> [max_repos]
```

Tests : `pytest` lance les tests unitaires ; `PROFILES_TEST_DB=1` + `POSTGRES_*` (base jetable initialisée par GitRepoSetup) active
les tests d'intégration (`TEST_ADMIN_USER` / `TEST_ADMIN_PASSWORD` pour le nettoyage : le rôle du collecteur n'a pas `DELETE` sur `github`).
