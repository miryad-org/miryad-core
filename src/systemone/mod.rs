//! Client « System One » (modèles de décision, `POST /v1/systemone`), ré-export de
//! `miryad_connectors::systemone` derrière la feature `systemone` (0.14.0, décision 2026-12-31) :
//! aucune copie dans la crate, les chemins consommés par les hôtes ne changent pas. Le module ne
//! monte aucune route HTTP et n'ouvre aucun état : le client ne garde que son pool `reqwest`. Voir
//! `dsd/miryad-core/systemone.md` pour le contexte et les décisions.

pub use miryad_connectors::systemone::{
    SystemOneClient, SystemOneConfig, SystemOneError, SystemOneRequest, SystemOneResponse,
};

#[cfg(test)]
mod tests {
    use crate::systemone::SystemOneClient;
    use crate::systemone::SystemOneConfig;
    use crate::systemone::SystemOneError;
    use crate::systemone::SystemOneRequest;
    use crate::systemone::SystemOneResponse;

    /// Scenario « les chemins plats existent » (`mod.sdd`) : les cinq types s'importent depuis
    /// `crate::systemone` et sont ceux de `miryad_connectors::systemone`. `type_name` porte le
    /// chemin de définition : une copie locale dans la crate rendrait
    /// `miryad_core::systemone::…` au lieu du chemin amont.
    #[test]
    fn les_chemins_plats_existent() {
        assert_eq!(
            std::any::type_name::<SystemOneClient>(),
            std::any::type_name::<miryad_connectors::systemone::SystemOneClient>()
        );
        assert_eq!(
            std::any::type_name::<SystemOneConfig>(),
            std::any::type_name::<miryad_connectors::systemone::SystemOneConfig>()
        );
        assert_eq!(
            std::any::type_name::<SystemOneRequest>(),
            std::any::type_name::<miryad_connectors::systemone::SystemOneRequest>()
        );
        assert_eq!(
            std::any::type_name::<SystemOneResponse>(),
            std::any::type_name::<miryad_connectors::systemone::SystemOneResponse>()
        );
        assert_eq!(
            std::any::type_name::<SystemOneError>(),
            std::any::type_name::<miryad_connectors::systemone::SystemOneError>()
        );
    }
}
