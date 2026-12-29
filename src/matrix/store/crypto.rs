// Portions de ce fichier (schéma des tables, formats de sérialisation et sémantique des opérations) suivent
// `matrix-sdk-sqlite` 0.18.0, réimplémentés sur SeaORM.
// Copyright 2022, 2026 The Matrix.org Foundation C.I.C.
// Licensed under the Apache License, Version 2.0 (http://www.apache.org/licenses/LICENSE-2.0).
// Modifié pour miryad-core : réécriture sur SeaORM (SQLite et PostgreSQL), autre découpage en fichiers.
// Le reste du fichier est sous la licence du dépôt (BSD-3-Clause), voir LICENSE et NOTICE.

//! `SeaOrmCryptoStore` : type public du store de chiffrement (`src/matrix/store/crypto.sdd`).
//!
//! Squelette provisoire : struct et `open` seulement, posés en avance par `crypto_account.sdd`.
//! L'`impl CryptoStore` et `store_config` viennent avec `crypto.sdd`.

use std::collections::HashMap;

use async_trait::async_trait;
use matrix_sdk::config::StoreConfig;
use matrix_sdk::cross_process_lock::{CrossProcessLockConfig, CrossProcessLockGeneration};
use matrix_sdk::ruma::events::secret::request::SecretName;
use matrix_sdk::ruma::{DeviceId, OwnedDeviceId, RoomId, TransactionId, UserId};
use matrix_sdk_crypto::olm::{
    Curve25519PublicKey, InboundGroupSession, OlmMessageHash, OutboundGroupSession,
    PrivateCrossSigningIdentity, SenderDataType, Session,
};
use matrix_sdk_crypto::store::CryptoStore;
use matrix_sdk_crypto::store::types::{
    BackupKeys, Changes, DehydratedDeviceKey, PendingChanges, RoomKeyCounts, RoomKeyWithheldEntry,
    RoomPendingKeyBundleDetails, RoomSettings, StoredRoomKeyBundleData, TrackedUser,
};
use matrix_sdk_crypto::{Account, DeviceData, GossipRequest, SecretInfo, UserIdentityData};
use sea_orm::sea_query::{Alias, Expr, ExprTrait, Query};
use sea_orm::{ConnectionTrait, DatabaseConnection, DatabaseTransaction, StatementBuilder, TransactionTrait};
use zeroize::Zeroizing;

use super::error::StoreError;
use super::kv::Kv;

/// Store de chiffrement d'un compte `matrix-sdk` adossé à la base `SeaORM` de l'hôte.
#[derive(Clone)]
pub struct SeaOrmCryptoStore {
    pub(super) kv: Kv,
    pub(super) db: DatabaseConnection,
}

impl std::fmt::Debug for SeaOrmCryptoStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeaOrmCryptoStore").finish_non_exhaustive()
    }
}

impl SeaOrmCryptoStore {
    /// Ouvre le store du compte `account_key` ; le cipher est créé au premier appel.
    ///
    /// # Errors
    ///
    /// `StoreError::Cipher` si la passphrase ne déchiffre pas le cipher existant,
    /// `StoreError::Db` si une table manque (migrations non appliquées par l'hôte).
    pub async fn open(
        db: DatabaseConnection,
        account_key: &str,
        passphrase: &str,
    ) -> Result<Self, StoreError> {
        let kv = Kv::open(db.clone(), account_key, passphrase).await?;
        Ok(Self { kv, db })
    }

    /// Efface toutes les lignes du compte `account_key` dans toutes les tables du store, dans
    /// **une** transaction : cipher compris (donc sans passphrase), les autres comptes sont
    /// intacts, un compte inconnu est un succès (`src/matrix/store/crypto.sdd`, amendement
    /// 2026-12-14). La liste des tables vient de ./migration.rs, source unique.
    ///
    /// # Errors
    ///
    /// `StoreError::Db` si la base ou la transaction échoue.
    pub async fn reset(db: &DatabaseConnection, account_key: &str) -> Result<(), StoreError> {
        let txn: DatabaseTransaction = db.begin().await?;
        let backend = db.get_database_backend();
        for table in super::migration::table_names() {
            let delete = Query::delete()
                .from_table(Alias::new(table))
                .and_where(Expr::col(Alias::new("account_key")).eq(account_key))
                .to_owned();
            txn.execute_raw(StatementBuilder::build(&delete, &backend))
                .await?;
        }
        txn.commit().await?;
        Ok(())
    }

    /// Configuration des stores d'un `Client` : ce store pour le chiffrement, les stores
    /// mémoire de `matrix-sdk` pour l'état, les événements et les médias (`src/matrix/store/mod.sdd`).
    #[must_use]
    pub fn store_config(&self, lock: CrossProcessLockConfig) -> StoreConfig {
        StoreConfig::new(lock).crypto_store(self.clone())
    }
}

/// Délégation pure vers les fonctions inhérentes des fichiers de domaine (`crypto.sdd`, tableau
/// de délégation). Une seule implémentation par méthode : celle du fichier qui la porte.
#[async_trait]
impl CryptoStore for SeaOrmCryptoStore {
    type Error = StoreError;

    async fn load_account(&self) -> Result<Option<Account>, StoreError> {
        self.load_account().await
    }

    async fn load_identity(&self) -> Result<Option<PrivateCrossSigningIdentity>, StoreError> {
        self.load_identity().await
    }

    /// Une seule `DatabaseTransaction` : compte, puis sessions, puis appareils, puis `commit`.
    /// Une erreur abandonne la transaction (rollback implicite de `SeaORM`) : aucun effet partiel.
    async fn save_changes(&self, changes: Changes) -> Result<(), StoreError> {
        // `Changes::is_empty` de matrix-sdk-crypto 0.18 ignore `room_key_backups_fully_downloaded`
        // et `rooms_pending_key_bundle` : on les teste explicitement, sinon ces écritures seraient perdues.
        if changes.is_empty()
            && changes.room_key_backups_fully_downloaded.is_empty()
            && changes.rooms_pending_key_bundle.is_empty()
        {
            return Ok(());
        }
        let txn: DatabaseTransaction = self.db.begin().await?;
        self.apply_account(&txn, &changes).await?;
        self.apply_sessions(&txn, &changes).await?;
        self.apply_devices(&txn, &changes).await?;
        txn.commit().await?;
        Ok(())
    }

    async fn save_pending_changes(&self, changes: PendingChanges) -> Result<(), StoreError> {
        self.save_pending_changes(changes).await
    }

    async fn save_inbound_group_sessions(
        &self,
        sessions: Vec<InboundGroupSession>,
        backed_up_to_version: Option<&str>,
    ) -> Result<(), StoreError> {
        self.save_inbound_group_sessions(sessions, backed_up_to_version)
            .await
    }

    async fn get_sessions(&self, sender_key: &str) -> Result<Option<Vec<Session>>, StoreError> {
        self.get_sessions(sender_key).await
    }

    async fn get_inbound_group_session(
        &self,
        room_id: &RoomId,
        session_id: &str,
    ) -> Result<Option<InboundGroupSession>, StoreError> {
        self.get_inbound_group_session(room_id, session_id).await
    }

    async fn get_withheld_info(
        &self,
        room_id: &RoomId,
        session_id: &str,
    ) -> Result<Option<RoomKeyWithheldEntry>, StoreError> {
        self.get_withheld_info(room_id, session_id).await
    }

    async fn get_withheld_sessions_by_room_id(
        &self,
        room_id: &RoomId,
    ) -> Result<Vec<RoomKeyWithheldEntry>, StoreError> {
        self.get_withheld_sessions_by_room_id(room_id).await
    }

    async fn get_inbound_group_sessions(&self) -> Result<Vec<InboundGroupSession>, StoreError> {
        self.get_inbound_group_sessions().await
    }

    async fn inbound_group_session_counts(
        &self,
        backup_version: Option<&str>,
    ) -> Result<RoomKeyCounts, StoreError> {
        self.inbound_group_session_counts(backup_version).await
    }

    async fn get_inbound_group_sessions_by_room_id(
        &self,
        room_id: &RoomId,
    ) -> Result<Vec<InboundGroupSession>, StoreError> {
        self.get_inbound_group_sessions_by_room_id(room_id).await
    }

    async fn get_inbound_group_sessions_for_device_batch(
        &self,
        curve_key: Curve25519PublicKey,
        sender_data_type: SenderDataType,
        after_session_id: Option<String>,
        limit: usize,
    ) -> Result<Vec<InboundGroupSession>, StoreError> {
        self.get_inbound_group_sessions_for_device_batch(curve_key, sender_data_type, after_session_id, limit)
            .await
    }

    async fn inbound_group_sessions_for_backup(
        &self,
        backup_version: &str,
        limit: usize,
    ) -> Result<Vec<InboundGroupSession>, StoreError> {
        self.inbound_group_sessions_for_backup(backup_version, limit)
            .await
    }

    async fn mark_inbound_group_sessions_as_backed_up(
        &self,
        backup_version: &str,
        room_and_session_ids: &[(&RoomId, &str)],
    ) -> Result<(), StoreError> {
        self.mark_inbound_group_sessions_as_backed_up(backup_version, room_and_session_ids)
            .await
    }

    async fn reset_backup_state(&self) -> Result<(), StoreError> {
        self.reset_backup_state().await
    }

    async fn load_backup_keys(&self) -> Result<BackupKeys, StoreError> {
        self.load_backup_keys().await
    }

    async fn load_dehydrated_device_pickle_key(&self) -> Result<Option<DehydratedDeviceKey>, StoreError> {
        self.load_dehydrated_device_pickle_key().await
    }

    async fn delete_dehydrated_device_pickle_key(&self) -> Result<(), StoreError> {
        self.delete_dehydrated_device_pickle_key().await
    }

    async fn get_outbound_group_session(
        &self,
        room_id: &RoomId,
    ) -> Result<Option<OutboundGroupSession>, StoreError> {
        self.get_outbound_group_session(room_id).await
    }

    async fn load_tracked_users(&self) -> Result<Vec<TrackedUser>, StoreError> {
        self.load_tracked_users().await
    }

    async fn save_tracked_users(&self, users: &[(&UserId, bool)]) -> Result<(), StoreError> {
        self.save_tracked_users(users).await
    }

    async fn get_device(
        &self,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Option<DeviceData>, StoreError> {
        self.get_device(user_id, device_id).await
    }

    async fn get_user_devices(
        &self,
        user_id: &UserId,
    ) -> Result<HashMap<OwnedDeviceId, DeviceData>, StoreError> {
        self.get_user_devices(user_id).await
    }

    /// Composition : compte chargé, puis identité de l'appareil. Compte absent : erreur explicite.
    async fn get_own_device(&self) -> Result<DeviceData, StoreError> {
        let account = self
            .load_account()
            .await?
            .ok_or_else(|| StoreError::Corrupt("pas de compte".to_owned()))?;
        Ok(DeviceData::from_account(&account))
    }

    async fn get_user_identity(&self, user_id: &UserId) -> Result<Option<UserIdentityData>, StoreError> {
        self.get_user_identity(user_id).await
    }

    async fn is_message_known(&self, message_hash: &OlmMessageHash) -> Result<bool, StoreError> {
        self.is_message_known(message_hash).await
    }

    async fn get_outgoing_secret_requests(
        &self,
        request_id: &TransactionId,
    ) -> Result<Option<GossipRequest>, StoreError> {
        self.get_outgoing_secret_requests(request_id).await
    }

    async fn get_secret_request_by_info(
        &self,
        secret_info: &SecretInfo,
    ) -> Result<Option<GossipRequest>, StoreError> {
        self.get_secret_request_by_info(secret_info).await
    }

    async fn get_unsent_secret_requests(&self) -> Result<Vec<GossipRequest>, StoreError> {
        self.get_unsent_secret_requests().await
    }

    async fn delete_outgoing_secret_requests(&self, request_id: &TransactionId) -> Result<(), StoreError> {
        self.delete_outgoing_secret_requests(request_id).await
    }

    async fn get_secrets_from_inbox(
        &self,
        secret_name: &SecretName,
    ) -> Result<Vec<Zeroizing<String>>, StoreError> {
        self.get_secrets_from_inbox(secret_name).await
    }

    async fn delete_secrets_from_inbox(&self, secret_name: &SecretName) -> Result<(), StoreError> {
        self.delete_secrets_from_inbox(secret_name).await
    }

    async fn get_room_settings(&self, room_id: &RoomId) -> Result<Option<RoomSettings>, StoreError> {
        self.get_room_settings(room_id).await
    }

    async fn get_received_room_key_bundle_data(
        &self,
        room_id: &RoomId,
        user_id: &UserId,
    ) -> Result<Option<StoredRoomKeyBundleData>, StoreError> {
        self.get_received_room_key_bundle_data(room_id, user_id).await
    }

    async fn get_pending_key_bundle_details_for_room(
        &self,
        room_id: &RoomId,
    ) -> Result<Option<RoomPendingKeyBundleDetails>, StoreError> {
        self.get_pending_key_bundle_details_for_room(room_id).await
    }

    async fn get_all_rooms_pending_key_bundles(
        &self,
    ) -> Result<Vec<RoomPendingKeyBundleDetails>, StoreError> {
        self.get_all_rooms_pending_key_bundles().await
    }

    async fn has_downloaded_all_room_keys(&self, room_id: &RoomId) -> Result<bool, StoreError> {
        self.has_downloaded_all_room_keys(room_id).await
    }

    async fn get_custom_value(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
        self.get_custom_value(key).await
    }

    async fn set_custom_value(&self, key: &str, value: Vec<u8>) -> Result<(), StoreError> {
        self.set_custom_value(key, value).await
    }

    async fn remove_custom_value(&self, key: &str) -> Result<(), StoreError> {
        self.remove_custom_value(key).await
    }

    async fn try_take_leased_lock(
        &self,
        lease_duration_ms: u32,
        key: &str,
        holder: &str,
    ) -> Result<Option<CrossProcessLockGeneration>, StoreError> {
        self.try_take_leased_lock(lease_duration_ms, key, holder).await
    }

    async fn next_batch_token(&self) -> Result<Option<String>, StoreError> {
        self.next_batch_token().await
    }

    async fn delete_next_batch_token(&self) -> Result<(), StoreError> {
        self.delete_next_batch_token().await
    }

    async fn close(&self) -> Result<(), StoreError> {
        self.close().await
    }

    async fn reopen(&self) -> Result<(), StoreError> {
        self.reopen().await
    }

    async fn get_size(&self) -> Result<Option<usize>, StoreError> {
        self.get_size().await
    }
}

#[cfg(test)]
mod tests {
    use super::super::error::StoreError;
    use super::SeaOrmCryptoStore;
    use matrix_sdk::ruma::UserId;
    use matrix_sdk_crypto::olm::Session;
    use matrix_sdk_crypto::store::CryptoStore;
    use matrix_sdk_crypto::store::types::{Changes, DeviceChanges, PendingChanges};
    use matrix_sdk_crypto::{Account, DeviceData};
    use sea_orm::sea_query::{Alias, Expr, Query};
    use sea_orm::{ConnectionTrait, DatabaseConnection, DbBackend, Statement, StatementBuilder, Value};
    use sea_orm_migration::MigratorTrait;

    const PASS: &str = "passphrase-1";

    struct StoreMigrator;

    impl MigratorTrait for StoreMigrator {
        fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
            super::super::migration::migrations()
        }
    }

    /// Base SQLite mémoire migrée. Une seule connexion : sans elle, chaque connexion
    /// du pool verrait sa propre base mémoire.
    async fn fresh_db() -> DatabaseConnection {
        let db = super::super::test_support::test_db().await;
        StoreMigrator::up(&db, None)
            .await
            .expect("store migrations apply over an empty base");
        db
    }

    async fn fresh_store(name: &str) -> SeaOrmCryptoStore {
        SeaOrmCryptoStore::open(fresh_db().await, name, PASS)
            .await
            .expect("store opens")
    }

    fn user(local: &str) -> matrix_sdk::ruma::OwnedUserId {
        UserId::parse(format!("@{local}:x")).expect("valid user id")
    }

    /// Sème une ligne dans chacune des tables du store pour `account` : colonnes `NOT NULL`
    /// seulement (le reste est nullable ou porte un défaut, ./migration.sdd). La liste des
    /// tables vient de ./migration.rs, source unique : le Scenario « reset efface un compte et
    /// lui seul » exige des lignes dans **toutes** les tables.
    async fn seed_all_tables(db: &DatabaseConnection, account: &str) {
        let backend = db.get_database_backend();
        for name in super::super::migration::table_names() {
            let suffix = name
                .strip_prefix(super::super::TABLE_PREFIX)
                .unwrap_or(name.as_str());
            let (columns, values): (Vec<&str>, Vec<Value>) = match suffix {
                "kv" => (
                    vec!["account_key", "key"],
                    // Clé neutre : la clé `cipher` est réservée au cipher exporté du compte
                    // (value NOT NULL en production) ; `open` la crée ou la relit.
                    vec![account.into(), "probe".into()],
                ),
                "olm_sessions" => (
                    vec!["account_key", "session_id"],
                    vec![account.into(), "$olm".into()],
                ),
                "inbound_group_sessions" => (
                    vec!["account_key", "room_id", "session_id"],
                    vec![account.into(), "!room:x".into(), "$megolm".into()],
                ),
                "outbound_group_sessions"
                | "room_settings"
                | "rooms_pending_key_bundle"
                | "room_keys_downloaded" => (
                    vec!["account_key", "room_id"],
                    vec![account.into(), "!room:x".into()],
                ),
                "withheld_sessions" => (
                    vec!["account_key", "room_id", "session_id"],
                    vec![account.into(), "!room:x".into(), "$olm".into()],
                ),
                "devices" => (
                    vec!["account_key", "user_id", "device_id"],
                    vec![account.into(), "@bot:x".into(), "DEV".into()],
                ),
                "identities" => (
                    vec!["account_key", "user_id"],
                    vec![account.into(), "@bot:x".into()],
                ),
                "tracked_users" => (
                    vec!["account_key", "user_id", "dirty"],
                    vec![account.into(), "@bot:x".into(), true.into()],
                ),
                "message_hashes" => (vec!["account_key", "hash"], vec![account.into(), "abc".into()]),
                "secret_requests" => (
                    vec!["account_key", "request_id", "info_key", "sent_out"],
                    vec![account.into(), "req".into(), "info".into(), false.into()],
                ),
                "secrets_inbox" => (
                    vec!["account_key", "secret_name", "seq"],
                    vec![account.into(), "m.secret".into(), 1_i64.into()],
                ),
                "room_key_bundles" => (
                    vec!["account_key", "room_id", "sender_user_id"],
                    vec![account.into(), "!room:x".into(), "@bot:x".into()],
                ),
                "leases" => (
                    vec!["account_key", "key", "holder", "expiration_ms", "generation"],
                    vec![
                        account.into(),
                        "lock".into(),
                        "holder".into(),
                        0_i64.into(),
                        1_i64.into(),
                    ],
                ),
                other => panic!("table inconnue du seed : {other}"),
            };
            let insert = Query::insert()
                .into_table(Alias::new(name.as_str()))
                .columns(columns.into_iter().map(Alias::new))
                .values(
                    values
                        .iter()
                        .map(|value| Expr::val(value.clone()))
                        .collect::<Vec<_>>(),
                )
                .expect("colonnes et valeurs alignées")
                .to_owned();
            db.execute_raw(StatementBuilder::build(&insert, &backend))
                .await
                .expect("seed : insertion réussie");
        }
    }

    /// Nombre de lignes de `account` dans la table `name`.
    async fn row_count(db: &DatabaseConnection, name: &str, account: &str) -> i64 {
        let backend = db.get_database_backend();
        // Placeholder propre au dialecte : `?` (SQLite) ou `$1` (PostgreSQL), comme ./kv.sdd.
        let placeholder = if backend == DbBackend::Postgres { "$1" } else { "?" };
        let row = db
            .query_one_raw(Statement::from_sql_and_values(
                backend,
                format!("SELECT COUNT(*) AS n FROM {name} WHERE account_key = {placeholder}"),
                [account.to_owned().into()],
            ))
            .await
            .expect("count query succeeds")
            .expect("COUNT returns one row");
        row.try_get("", "n").expect("column n is readable")
    }

    // Scenario: reset efface un compte et lui seul (2026-12-14)
    // Given deux comptes ayant chacun des lignes dans toutes les tables du store
    // When reset est appelé pour le premier, avec sa passphrase inconnue de l'appelant
    // Then il ne reste aucune ligne de ce compte, les lignes du second sont intactes, et un
    //   open du premier avec une nouvelle passphrase réussit
    #[tokio::test]
    async fn reset_erases_one_account_and_only_it() {
        let db = fresh_db().await;
        seed_all_tables(&db, "a").await;
        seed_all_tables(&db, "b").await;
        // Le premier compte est ouvert avec une passphrase que l'appelant de `reset` ignore :
        // `reset` n'en a pas besoin (cipher compris).
        SeaOrmCryptoStore::open(db.clone(), "a", "p1")
            .await
            .expect("open a");
        SeaOrmCryptoStore::reset(&db, "a").await.expect("reset a");
        for name in super::super::migration::table_names() {
            assert_eq!(
                row_count(&db, &name, "a").await,
                0,
                "aucune ligne de « a » ne reste dans {name}"
            );
            assert!(
                row_count(&db, &name, "b").await > 0,
                "les lignes de « b » sont intactes dans {name}"
            );
        }
        SeaOrmCryptoStore::open(db, "a", "nouvelle-passphrase")
            .await
            .expect("open a avec une nouvelle passphrase après reset");
    }

    /// Session Olm sortante de `ours` vers `theirs` (un one-time key frais par session).
    fn outbound_olm_session(ours: &Account, theirs: &mut Account) -> Session {
        theirs.generate_one_time_keys(1);
        let one_time_keys = theirs.signed_one_time_keys();
        let device = DeviceData::from_account(theirs);
        ours.create_outbound_session(&device, &one_time_keys, ours.device_keys())
            .expect("olm session towards the other account")
    }

    // Scenario local : deux open sur la même base avec la même passphrase réussissent
    #[tokio::test]
    async fn two_opens_with_same_passphrase_succeed() {
        let db = fresh_db().await;
        SeaOrmCryptoStore::open(db.clone(), "acc", "pass")
            .await
            .expect("first open");
        SeaOrmCryptoStore::open(db, "acc", "pass")
            .await
            .expect("second open with the same passphrase");
    }

    // Scenario: save_changes est atomique
    // Given un Changes portant une session Olm et un appareil, et la table `devices` supprimée avant l'appel
    // When save_changes est appelé
    // Then le résultat est Err et get_sessions ne retrouve pas la session Olm (rollback)
    #[tokio::test]
    async fn save_changes_is_atomic() {
        let store = fresh_store("acc").await;
        let ours = Account::new(&user("alice"));
        let mut bob = Account::new(&user("bob"));
        let session = outbound_olm_session(&ours, &mut bob);
        let bob_key = bob.identity_keys().curve25519.to_base64();
        let new_device = DeviceData::from_account(&bob);
        store
            .save_pending_changes(PendingChanges { account: Some(ours) })
            .await
            .expect("save our account");
        // Table `devices` : `miryad_matrix_devices` (./migration.sdd, préfixe TABLE_PREFIX).
        store
            .db
            .execute_unprepared("DROP TABLE miryad_matrix_devices")
            .await
            .expect("drop the devices table");
        let changes = Changes {
            sessions: vec![session],
            devices: DeviceChanges {
                new: vec![new_device],
                changed: vec![],
                deleted: vec![],
            },
            ..Default::default()
        };
        let result = CryptoStore::save_changes(&store, changes).await;
        assert!(result.is_err(), "save_changes doit échouer sans la table devices");
        assert!(
            store
                .get_sessions(&bob_key)
                .await
                .expect("read sessions after rollback")
                .is_none(),
            "rollback : la session Olm n'est pas persistée"
        );
    }

    // Must : Changes vide = succès sans écriture
    #[tokio::test]
    async fn empty_changes_succeed_without_writing() {
        let store = fresh_store("acc").await;
        CryptoStore::save_changes(&store, Changes::default())
            .await
            .expect("empty changes are accepted");
        assert!(
            CryptoStore::load_account(&store)
                .await
                .expect("load account")
                .is_none(),
            "aucun compte écrit"
        );
    }

    // Scenario: deux comptes cohabitent dans une base
    #[tokio::test]
    async fn two_accounts_share_a_database_without_mixing() {
        let db = fresh_db().await;
        let store_a = SeaOrmCryptoStore::open(db.clone(), "a", PASS)
            .await
            .expect("open a");
        let store_b = SeaOrmCryptoStore::open(db, "b", PASS).await.expect("open b");
        let acc_a = Account::new(&user("alice"));
        let acc_b = Account::new(&user("bob"));
        let key_a = acc_a.identity_keys().curve25519;
        let key_b = acc_b.identity_keys().curve25519;
        store_a
            .save_pending_changes(PendingChanges { account: Some(acc_a) })
            .await
            .expect("save a");
        store_b
            .save_pending_changes(PendingChanges { account: Some(acc_b) })
            .await
            .expect("save b");
        let loaded_a = CryptoStore::load_account(&store_a)
            .await
            .expect("load a")
            .expect("account a present");
        let loaded_b = CryptoStore::load_account(&store_b)
            .await
            .expect("load b")
            .expect("account b present");
        assert_eq!(loaded_a.identity_keys().curve25519, key_a);
        assert_eq!(loaded_b.identity_keys().curve25519, key_b);
        assert_ne!(loaded_a.identity_keys().curve25519, key_b);
    }

    // Scenario: la passphrase protège les données
    #[tokio::test]
    async fn wrong_passphrase_is_a_cipher_error() {
        let db = fresh_db().await;
        let store = SeaOrmCryptoStore::open(db.clone(), "acc", "p1")
            .await
            .expect("open with p1");
        store
            .save_pending_changes(PendingChanges {
                account: Some(Account::new(&user("alice"))),
            })
            .await
            .expect("save account with p1");
        let err = SeaOrmCryptoStore::open(db, "acc", "p2")
            .await
            .expect_err("second open with p2 must fail");
        assert!(
            matches!(err, StoreError::Cipher(_)),
            "variante inattendue : {err:?}"
        );
    }
}

/// Suite de conformité officielle `matrix-sdk-crypto` 0.18 (`./crypto.sdd`, Must « Suite de conformité »).
#[cfg(test)]
mod conformance {
    // Les `#[cfg(feature = "experimental-…")]` de la macro officielle sont évalués contre les features de cette crate (crypto.sdd).
    #![allow(unexpected_cfgs)]
    // Le `#[ignore]` de `test_save_inbound_group_session_from_old_backup` est celui de la macro amont, sans raison écrite : on ne le modifie pas (crypto.sdd, Must « Suite de conformité »).
    #![allow(clippy::ignore_without_reason)]

    use std::sync::{Arc, Mutex, OnceLock, PoisonError};

    use matrix_sdk_crypto::olm::StaticAccountData;
    use sea_orm::DatabaseConnection;
    use sea_orm_migration::MigratorTrait;

    use super::*;

    const DEFAULT_PASSPHRASE: &str = "passphrase-suite";

    struct StoreMigrator;

    impl MigratorTrait for StoreMigrator {
        fn migrations() -> Vec<Box<dyn sea_orm_migration::MigrationTrait>> {
            super::super::migration::migrations()
        }
    }

    /// Bases nommées : `clear_data = false` rouvre la base existante (persistance), `true` en crée une neuve.
    static DATABASES: OnceLock<Mutex<HashMap<String, DatabaseConnection>>> = OnceLock::new();

    async fn database_for(name: &str, clear_data: bool) -> DatabaseConnection {
        let registry = DATABASES.get_or_init(|| Mutex::new(HashMap::new()));
        if !clear_data {
            let existing = registry
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(name)
                .cloned();
            if let Some(db) = existing {
                return db;
            }
        }
        // Une seule connexion : sans elle, chaque connexion du pool verrait sa propre base mémoire.
        let db = super::super::test_support::test_db().await;
        StoreMigrator::up(&db, None)
            .await
            .expect("store migrations apply over an empty base");
        registry
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_owned(), db.clone());
        db
    }

    /// Store fourni à la suite : `SeaOrmCryptoStore` délégué, plus le `StaticAccountData` du compte
    /// pour `get_static_account` (méthode synchrone exigée par la suite, absente du store de production).
    #[derive(Clone, Debug)]
    struct ProbeStore {
        inner: SeaOrmCryptoStore,
        static_account: Arc<Mutex<Option<StaticAccountData>>>,
    }

    impl ProbeStore {
        fn get_static_account(&self) -> Option<StaticAccountData> {
            self.static_account
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        }
    }

    /// Fournit à la macro officielle un store neuf (`clear_data`) ou rouvert (`!clear_data`).
    async fn get_store(name: &str, passphrase: Option<&str>, clear_data: bool) -> ProbeStore {
        let db = database_for(name, clear_data).await;
        let inner = SeaOrmCryptoStore::open(db, name, passphrase.unwrap_or(DEFAULT_PASSPHRASE))
            .await
            .expect("store opens");
        let static_account = inner
            .load_account()
            .await
            .expect("load account")
            .map(|account| account.static_data().clone());
        ProbeStore {
            inner,
            static_account: Arc::new(Mutex::new(static_account)),
        }
    }

    #[async_trait]
    impl CryptoStore for ProbeStore {
        type Error = StoreError;

        async fn save_pending_changes(&self, changes: PendingChanges) -> Result<(), StoreError> {
            let static_account = changes
                .account
                .as_ref()
                .map(|account| account.static_data().clone());
            CryptoStore::save_pending_changes(&self.inner, changes).await?;
            if let Some(data) = static_account {
                *self.static_account.lock().unwrap_or_else(PoisonError::into_inner) = Some(data);
            }
            Ok(())
        }

        async fn load_account(&self) -> Result<Option<Account>, StoreError> {
            CryptoStore::load_account(&self.inner).await
        }

        async fn load_identity(&self) -> Result<Option<PrivateCrossSigningIdentity>, StoreError> {
            CryptoStore::load_identity(&self.inner).await
        }

        async fn save_changes(&self, changes: Changes) -> Result<(), StoreError> {
            CryptoStore::save_changes(&self.inner, changes).await
        }

        async fn save_inbound_group_sessions(
            &self,
            sessions: Vec<InboundGroupSession>,
            backed_up_to_version: Option<&str>,
        ) -> Result<(), StoreError> {
            CryptoStore::save_inbound_group_sessions(&self.inner, sessions, backed_up_to_version).await
        }

        async fn get_sessions(&self, sender_key: &str) -> Result<Option<Vec<Session>>, StoreError> {
            CryptoStore::get_sessions(&self.inner, sender_key).await
        }

        async fn get_inbound_group_session(
            &self,
            room_id: &RoomId,
            session_id: &str,
        ) -> Result<Option<InboundGroupSession>, StoreError> {
            CryptoStore::get_inbound_group_session(&self.inner, room_id, session_id).await
        }

        async fn get_withheld_info(
            &self,
            room_id: &RoomId,
            session_id: &str,
        ) -> Result<Option<RoomKeyWithheldEntry>, StoreError> {
            CryptoStore::get_withheld_info(&self.inner, room_id, session_id).await
        }

        async fn get_withheld_sessions_by_room_id(
            &self,
            room_id: &RoomId,
        ) -> Result<Vec<RoomKeyWithheldEntry>, StoreError> {
            CryptoStore::get_withheld_sessions_by_room_id(&self.inner, room_id).await
        }

        async fn get_inbound_group_sessions(&self) -> Result<Vec<InboundGroupSession>, StoreError> {
            CryptoStore::get_inbound_group_sessions(&self.inner).await
        }

        async fn inbound_group_session_counts(
            &self,
            backup_version: Option<&str>,
        ) -> Result<RoomKeyCounts, StoreError> {
            CryptoStore::inbound_group_session_counts(&self.inner, backup_version).await
        }

        async fn get_inbound_group_sessions_by_room_id(
            &self,
            room_id: &RoomId,
        ) -> Result<Vec<InboundGroupSession>, StoreError> {
            CryptoStore::get_inbound_group_sessions_by_room_id(&self.inner, room_id).await
        }

        async fn get_inbound_group_sessions_for_device_batch(
            &self,
            curve_key: Curve25519PublicKey,
            sender_data_type: SenderDataType,
            after_session_id: Option<String>,
            limit: usize,
        ) -> Result<Vec<InboundGroupSession>, StoreError> {
            CryptoStore::get_inbound_group_sessions_for_device_batch(
                &self.inner,
                curve_key,
                sender_data_type,
                after_session_id,
                limit,
            )
            .await
        }

        async fn inbound_group_sessions_for_backup(
            &self,
            backup_version: &str,
            limit: usize,
        ) -> Result<Vec<InboundGroupSession>, StoreError> {
            CryptoStore::inbound_group_sessions_for_backup(&self.inner, backup_version, limit).await
        }

        async fn mark_inbound_group_sessions_as_backed_up(
            &self,
            backup_version: &str,
            room_and_session_ids: &[(&RoomId, &str)],
        ) -> Result<(), StoreError> {
            CryptoStore::mark_inbound_group_sessions_as_backed_up(
                &self.inner,
                backup_version,
                room_and_session_ids,
            )
            .await
        }

        async fn reset_backup_state(&self) -> Result<(), StoreError> {
            CryptoStore::reset_backup_state(&self.inner).await
        }

        async fn load_backup_keys(&self) -> Result<BackupKeys, StoreError> {
            CryptoStore::load_backup_keys(&self.inner).await
        }

        async fn load_dehydrated_device_pickle_key(&self) -> Result<Option<DehydratedDeviceKey>, StoreError> {
            CryptoStore::load_dehydrated_device_pickle_key(&self.inner).await
        }

        async fn delete_dehydrated_device_pickle_key(&self) -> Result<(), StoreError> {
            CryptoStore::delete_dehydrated_device_pickle_key(&self.inner).await
        }

        async fn get_outbound_group_session(
            &self,
            room_id: &RoomId,
        ) -> Result<Option<OutboundGroupSession>, StoreError> {
            CryptoStore::get_outbound_group_session(&self.inner, room_id).await
        }

        async fn load_tracked_users(&self) -> Result<Vec<TrackedUser>, StoreError> {
            CryptoStore::load_tracked_users(&self.inner).await
        }

        async fn save_tracked_users(&self, users: &[(&UserId, bool)]) -> Result<(), StoreError> {
            CryptoStore::save_tracked_users(&self.inner, users).await
        }

        async fn get_device(
            &self,
            user_id: &UserId,
            device_id: &DeviceId,
        ) -> Result<Option<DeviceData>, StoreError> {
            CryptoStore::get_device(&self.inner, user_id, device_id).await
        }

        async fn get_user_devices(
            &self,
            user_id: &UserId,
        ) -> Result<HashMap<OwnedDeviceId, DeviceData>, StoreError> {
            CryptoStore::get_user_devices(&self.inner, user_id).await
        }

        async fn get_own_device(&self) -> Result<DeviceData, StoreError> {
            CryptoStore::get_own_device(&self.inner).await
        }

        async fn get_user_identity(&self, user_id: &UserId) -> Result<Option<UserIdentityData>, StoreError> {
            CryptoStore::get_user_identity(&self.inner, user_id).await
        }

        async fn is_message_known(&self, message_hash: &OlmMessageHash) -> Result<bool, StoreError> {
            CryptoStore::is_message_known(&self.inner, message_hash).await
        }

        async fn get_outgoing_secret_requests(
            &self,
            request_id: &TransactionId,
        ) -> Result<Option<GossipRequest>, StoreError> {
            CryptoStore::get_outgoing_secret_requests(&self.inner, request_id).await
        }

        async fn get_secret_request_by_info(
            &self,
            secret_info: &SecretInfo,
        ) -> Result<Option<GossipRequest>, StoreError> {
            CryptoStore::get_secret_request_by_info(&self.inner, secret_info).await
        }

        async fn get_unsent_secret_requests(&self) -> Result<Vec<GossipRequest>, StoreError> {
            CryptoStore::get_unsent_secret_requests(&self.inner).await
        }

        async fn delete_outgoing_secret_requests(
            &self,
            request_id: &TransactionId,
        ) -> Result<(), StoreError> {
            CryptoStore::delete_outgoing_secret_requests(&self.inner, request_id).await
        }

        async fn get_secrets_from_inbox(
            &self,
            secret_name: &SecretName,
        ) -> Result<Vec<Zeroizing<String>>, StoreError> {
            CryptoStore::get_secrets_from_inbox(&self.inner, secret_name).await
        }

        async fn delete_secrets_from_inbox(&self, secret_name: &SecretName) -> Result<(), StoreError> {
            CryptoStore::delete_secrets_from_inbox(&self.inner, secret_name).await
        }

        async fn get_room_settings(&self, room_id: &RoomId) -> Result<Option<RoomSettings>, StoreError> {
            CryptoStore::get_room_settings(&self.inner, room_id).await
        }

        async fn get_received_room_key_bundle_data(
            &self,
            room_id: &RoomId,
            user_id: &UserId,
        ) -> Result<Option<StoredRoomKeyBundleData>, StoreError> {
            CryptoStore::get_received_room_key_bundle_data(&self.inner, room_id, user_id).await
        }

        async fn get_pending_key_bundle_details_for_room(
            &self,
            room_id: &RoomId,
        ) -> Result<Option<RoomPendingKeyBundleDetails>, StoreError> {
            CryptoStore::get_pending_key_bundle_details_for_room(&self.inner, room_id).await
        }

        async fn get_all_rooms_pending_key_bundles(
            &self,
        ) -> Result<Vec<RoomPendingKeyBundleDetails>, StoreError> {
            CryptoStore::get_all_rooms_pending_key_bundles(&self.inner).await
        }

        async fn has_downloaded_all_room_keys(&self, room_id: &RoomId) -> Result<bool, StoreError> {
            CryptoStore::has_downloaded_all_room_keys(&self.inner, room_id).await
        }

        async fn get_custom_value(&self, key: &str) -> Result<Option<Vec<u8>>, StoreError> {
            CryptoStore::get_custom_value(&self.inner, key).await
        }

        async fn set_custom_value(&self, key: &str, value: Vec<u8>) -> Result<(), StoreError> {
            CryptoStore::set_custom_value(&self.inner, key, value).await
        }

        async fn remove_custom_value(&self, key: &str) -> Result<(), StoreError> {
            CryptoStore::remove_custom_value(&self.inner, key).await
        }

        async fn try_take_leased_lock(
            &self,
            lease_duration_ms: u32,
            key: &str,
            holder: &str,
        ) -> Result<Option<CrossProcessLockGeneration>, StoreError> {
            CryptoStore::try_take_leased_lock(&self.inner, lease_duration_ms, key, holder).await
        }

        async fn next_batch_token(&self) -> Result<Option<String>, StoreError> {
            CryptoStore::next_batch_token(&self.inner).await
        }

        async fn delete_next_batch_token(&self) -> Result<(), StoreError> {
            CryptoStore::delete_next_batch_token(&self.inner).await
        }

        async fn close(&self) -> Result<(), StoreError> {
            CryptoStore::close(&self.inner).await
        }

        async fn reopen(&self) -> Result<(), StoreError> {
            CryptoStore::reopen(&self.inner).await
        }

        async fn get_size(&self) -> Result<Option<usize>, StoreError> {
            CryptoStore::get_size(&self.inner).await
        }
    }

    matrix_sdk_crypto::cryptostore_integration_tests!();
    matrix_sdk_crypto::cryptostore_integration_tests_time!();
}
