# Fiche pour la revue d'architecture (séance 8, environ 6 minutes)

**Auteur :** Malo Hery

## Le fil en 6 minutes

1. **Le besoin (30 s).** Clics, commandes et paiements d'un site e-commerce, en batch et en continu. Trois attentes : des indicateurs fiables, des données propres pour un futur modèle de recommandation, et une plateforme qui résiste aux pics, aux retards et aux pannes.

2. **Le schéma (1 min).** Montrer `docs/architecture.md` et suivre les flèches :
   - le simulateur alimente Kafka (flux) et les exports (historique) ;
   - Bronze garde le brut rejouable, Silver nettoie, Gold calcule ;
   - à côté, Cassandra (clics) et CockroachDB (argent).

3. **Pourquoi deux bases (1 min).**
   - **Cassandra** pour les clics. C'est le plus gros volume, en ajout seul, avec des requêtes connues d'avance par clé. Écriture sans maître, cohérence réglable : **AP**. Perdre ou relire un peu tard un clic est acceptable.
   - **CockroachDB** pour l'argent : transactions ACID, SERIALIZABLE, contraintes. Raft sur 3 réplicas : **CP**. Sans majorité, il refuse d'écrire plutôt que de diverger.
   - Phrase clé : « je choisis la cohérence là où une erreur coûte de l'argent, la disponibilité là où une erreur coûte un clic ».

4. **Partitionnement et point chaud (1 min).**
   - Kafka : `clicks` a pour clé `user_id`, ce qui garde l'ordre par client. `orders` et `payments` ont pour clé `order_id`, ce qui met une commande et son paiement dans la même partition.
   - Cassandra : `(user_id, mois)` et `(product_id, jour)`. Le produit P00042, à 40 % des clics, crée une partition énorme : on la casse avec un `seau` de 0 à 15.
   - Spark : le même skew se voit dans le stage de jointure (une task reçoit 40 % des lignes). Trois corrections ont été mesurées : salage, AQE `skewJoin` et broadcast.

5. **Les garanties prouvées (1 min 30).**
   - Silver retrouve **exactement** les doublons et les lignes invalides injectés (rapport JSON). Un paiement réémis ne compte qu'une fois.
   - Delta : lecture d'une version antérieure et `RESTORE` après un mauvais lot.
   - Streaming : temps événement, watermark de 2 min, déduplication, checkpoints. Après un `kill -9` du driver, **pas de perte ni de doublon** (Kafka = Bronze), car le puits Delta est idempotent.
   - CockroachDB : 1 nœud arrêté, le service continue ; 2 nœuds arrêtés, les écritures sont bloquées ; la reprise est mesurée.

6. **Limites honnêtes (30 s).**
   - Une seule machine : on démontre des mécanismes, pas des performances de cluster.
   - Cassandra et Kafka n'ont qu'un nœud.
   - Reprise n'est pas haute disponibilité.
   - Le producteur Python plafonne le débit.

## Questions probables, réponses courtes

| Question | Réponse |
|---|---|
| Pourquoi pas tout dans CockroachDB ? | Il le pourrait, mais 5 millions de clics par mois en transactions SERIALIZABLE répliquées par Raft coûtent cher pour une donnée qui n'en a pas besoin. Cassandra écrit plus vite et à moindre coût, sans coordination. |
| Que se passe-t-il pendant une partition réseau ? | CockroachDB : le côté majoritaire continue, le minoritaire refuse (CP). Cassandra en ONE : les deux côtés écrivent et réconcilient par horodatage (LWW) ; en QUORUM : le côté minoritaire refuse. |
| Exactly-once, vraiment ? | De Kafka jusqu'aux tables Delta, oui : offsets dans le checkpoint et commit Delta idempotent par micro-lot. Pas côté producteur : une réémission du producteur crée un nouveau message, que la déduplication sur `event_id` et `payment_id` absorbe. |
| Que deviennent les événements trop tardifs ? | Ils sont exclus des fenêtres (compteur `numRowsDroppedByWatermark`), mais gardés en Bronze. Un recalcul batch peut corriger la fenêtre. Plus le watermark est grand, moins on en perd, mais plus le résultat est tardif et plus l'état est gros. |
| Pourquoi Spark et pas Flink ? | Un seul moteur et une seule API pour le batch et le flux ; quelques secondes de latence suffisent. Flink fait mieux en latence (TP 11 : environ 33 s pour une fenêtre d'1 min, dues au watermark de 30 s, pas au moteur). |
| Pourquoi Delta et pas Iceberg ? | Intégration native à Spark 3.5, puits de streaming transactionnel, time travel et `RESTORE` en SQL. Iceberg serait préférable avec plusieurs moteurs (Trino, Flink). |
| Comment éviter la fuite de données dans Feast ? | Chaque instantané est daté du lendemain à 00:00, quand sa valeur est connue. La jointure à date ne prend que des instantanés antérieurs. Le contrôle à la main sur Silver est égal. |
| Kubernetes apporte quoi ici ? | Le driver crée ses executors comme des pods, avec des `requests` et `limits`, un ServiceAccount et un RBAC limité au namespace. En production : Spark Operator (`SparkApplication`), redémarrage automatique, plusieurs nœuds. |
