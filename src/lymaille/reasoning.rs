//! Raisonnement du modèle diffusé par défaut, plafond configurable par l'hôte
//! (`src/lymaille/reasoning.sdd`).
//!
//! Arbitrage du développeur principal du 2026-12-21 : **le raisonnement est le défaut, son
//! absence est l'option** (lymaille 0.7.3, issue lymaille#48) : `lymaille` n'émet
//! `ReasoningDelta` que si le profil de modèle appelle `ModelProfile::with_reasoning_events`.
//! L'hôte pose une fois le plafond par défaut au démarrage via [`configure_reasoning`] ; il
//! s'applique aux profils **lus** par le store (`SeaProfileStore::get_profile`, ./store/catalog.rs)
//! qui ne portent pas déjà leur propre réglage ; un profil qui porte `reasoning_events` garde sa
//! valeur (`cap_chars: 0` n'émet rien : c'est la façon, par profil, de désactiver). Le JSON stocké
//! n'est jamais réécrit : le défaut n'existe que dans le profil rendu au moteur.
//!
//! La présence du réglage se lit dans le JSON **stocké** : `lymaille` 0.7.3 n'expose
//! `reasoning_events()` que sur `ResolvedProfile`, pas sur `ModelProfile`.

use std::sync::OnceLock;

use ::lymaille::ModelProfile;

use crate::lymaille::error::LymailleError;

/// Plafond par défaut du raisonnement, en caractères (`src/lymaille/reasoning.sdd`) : 256 Ki
/// caractères par tour, l'équivalent de 64 Ki jetons à environ 4 caractères par jeton.
pub const DEFAULT_REASONING_CAP_CHARS: u64 = 262_144;

/// Cellule de configuration au démarrage (`Tasks` de ../reasoning.sdd : cellule de processus) —
/// lue uniquement par [`apply_default`], posée uniquement par [`configure_reasoning`]. Jamais
/// posée, le défaut effectif est `Some(DEFAULT_REASONING_CAP_CHARS)`.
static DEFAULT_CAP: OnceLock<Option<u64>> = OnceLock::new();

/// Pose **une fois** le plafond par défaut du processus : `Some(n)` (y compris `Some(0)`, qui
/// n'émet rien) ou `None` (aucun défaut : seuls les profils qui portent leur propre réglage
/// émettent). Sans appel, le défaut effectif est `Some(DEFAULT_REASONING_CAP_CHARS)`.
///
/// # Errors
///
/// [`LymailleError::Config`] (`MRD-LYMAILLE-008`) au texte fixe `reasoning default already
/// configured` si un défaut a déjà été posé — sans changement : la première valeur reste
/// effective (même doctrine que `triggers::configure`, cellule de processus non réinitialisable).
pub fn configure_reasoning(cap_chars: Option<u64>) -> Result<(), LymailleError> {
    DEFAULT_CAP
        .set(cap_chars)
        .map_err(|_| LymailleError::Config("reasoning default already configured".to_string()))
}

/// Défaut effectif du processus : la cellule posée, sinon le plafond documenté. Consommé par
/// [`apply_default`] et par `./http/routes.rs` (rendu de l'historique, tâche « Plafond effectif »
/// de `./http/routes.sdd`, 2026-12-23).
pub(crate) fn effective_default() -> Option<u64> {
    match DEFAULT_CAP.get() {
        Some(cap) => *cap,
        None => Some(DEFAULT_REASONING_CAP_CHARS),
    }
}

/// Applique le défaut effectif du processus au profil désérialisé du JSON stocké `stored`
/// (`./store/catalog.rs`, `get_profile`). Pur (aucune E/S) ; ne modifie ni le nom, ni le
/// fournisseur, ni aucun autre champ du profil.
pub(crate) fn apply_default(stored: &serde_json::Value, profile: ModelProfile) -> ModelProfile {
    apply_default_avec(stored, profile, effective_default())
}

/// Variante de [`apply_default`] prenant le défaut en paramètre : les tests des `Scenario` qui
/// dépendent d'une pose (`configure_reasoning`) passent par cette couture sans dépendre de
/// l'état du processus de test (`Tasks` de ../reasoning.sdd).
///
/// Si `stored` porte une clé `reasoning_events` non nulle, le profil est rendu tel quel ; sinon,
/// si le défaut effectif est `Some(cap)`, le profil `.with_reasoning_events(cap)` ; si le défaut
/// effectif est `None`, le profil tel quel.
pub(crate) fn apply_default_avec(
    stored: &serde_json::Value,
    profile: ModelProfile,
    defaut: Option<u64>,
) -> ModelProfile {
    let porte_son_reglage = matches!(
        stored.get("reasoning_events"),
        Some(valeur) if !valeur.is_null()
    );
    if porte_son_reglage {
        return profile;
    }
    match defaut {
        Some(cap) => {
            // Aucune trace du texte du raisonnement ; seul le plafond est journalisé (`Must`).
            tracing::debug!(
                profile = profile.name(),
                cap_chars = cap,
                "reasoning default applied"
            );
            profile.with_reasoning_events(cap)
        }
        None => profile,
    }
}

#[cfg(test)]
mod tests {
    use super::DEFAULT_REASONING_CAP_CHARS;
    use super::apply_default;
    use super::apply_default_avec;
    use ::lymaille::ModelProfile;

    fn profil() -> ModelProfile {
        ModelProfile::new(
            "qwen".to_string(),
            "local".to_string(),
            "qwen3.8-flash".to_string(),
        )
    }

    fn json_sans_reglage() -> serde_json::Value {
        serde_json::json!({"name": "qwen", "provider": "local", "model": "qwen3.8-flash"})
    }

    /// `cap_chars` de `reasoning_events` du profil rendu, relu en sérialisant le profil rendu.
    fn cap_rendu(profil: &ModelProfile) -> Option<u64> {
        serde_json::to_value(profil)
            .expect("sérialisation du profil rendu")
            .get("reasoning_events")
            .and_then(|reglage| reglage.get("cap_chars"))
            .and_then(serde_json::Value::as_u64)
    }

    /// `Scenario` « sans configuration, un profil sans réglage reçoit le plafond par défaut » :
    /// ce binaire de tests n'appelle jamais `configure_reasoning` (la cellule `OnceLock` est
    /// réservée au processus dédié de `/tests/lymaille_reasoning.rs`) — le défaut effectif est
    /// donc `Some(DEFAULT_REASONING_CAP_CHARS)`.
    #[test]
    fn sans_configuration_un_profil_sans_reglage_recoit_le_plafond_par_defaut() {
        let rendu = apply_default(&json_sans_reglage(), profil());
        assert_eq!(
            cap_rendu(&rendu),
            Some(DEFAULT_REASONING_CAP_CHARS),
            "le profil rendu porte le plafond par défaut de {DEFAULT_REASONING_CAP_CHARS} caractères"
        );
    }

    /// `Scenario` « un profil qui porte son réglage le garde » : `cap_chars` 1000 et 0 (la façon,
    /// par profil, de désactiver) conservés tels quels.
    #[test]
    fn un_profil_qui_porte_son_reglage_le_garde() {
        for cap in [1000u64, 0] {
            let stocke = serde_json::json!({
                "name": "qwen",
                "provider": "local",
                "model": "qwen3.8-flash",
                "reasoning_events": {"cap_chars": cap},
            });
            let profil = serde_json::from_value::<ModelProfile>(stocke.clone())
                .expect("désérialisation du profil stocké");
            let rendu = apply_default(&stocke, profil);
            assert_eq!(
                cap_rendu(&rendu),
                Some(cap),
                "le réglage porté par le profil est conservé (cap {cap})"
            );
        }
    }

    /// `Scenario` « `configure_reasoning(Some(n))` change le défaut, `None` le retire » — processus
    /// séparé impossible en test inline : la couture interne [`apply_default_avec`] prend le défaut
    /// en paramètre (`Tasks` de ../reasoning.sdd). La pose réelle est prouvée par
    /// `/tests/lymaille_reasoning.rs`.
    #[test]
    fn la_couture_porte_le_defaut_et_sait_le_retirer() {
        let sans_cle = json_sans_reglage();
        let rendu = apply_default_avec(&sans_cle, profil(), Some(4096));
        assert_eq!(
            cap_rendu(&rendu),
            Some(4096),
            "un défaut `Some(4096)` rendu par la couture porte 4096"
        );
        let rendu_sans = apply_default_avec(&sans_cle, profil(), None);
        assert_eq!(
            cap_rendu(&rendu_sans),
            None,
            "un défaut `None` rendu par la couture laisse le profil sans `reasoning_events`"
        );
    }
}
