//! Presets: named sets of search options.

use std::collections::BTreeMap;
use std::time::Duration;

use hashtally::{SearchOptions, vote_floor};
use serde::Deserialize;

/// The name of the preset a server has without a configuration file, and
/// the default's name unless a file says another.
pub const DEFAULT_PRESET: &str = "default";

/// The base of the default floor: the fewest total votes.
const FLOOR_BASE: u32 = 16;

/// The density of the default floor: votes per query row.
const FLOOR_DENSITY: f64 = 0.02;

/// The largest target of a preset, in milliseconds: no request is let take
/// more than a minute.
const MAX_TARGET_MS: u64 = 60_000;

/// How a search's floor on total votes is chosen.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Floor {
    /// This many votes, however long the query.
    Fixed(u32),
    /// `hashtally::vote_floor(rows, base, density)`: proportional to the
    /// query's rows, never under `base`.
    PerRow {
        /// The fewest votes.
        base: u32,
        /// Votes wanted per query row.
        density: f64,
    },
}

/// The search options a preset names. A request that names a preset runs
/// with these, except for the options it sets itself.
///
/// `SearchOptions::max_votes` and the lowest floor any search runs with
/// belong to the server rather than to a preset: they protect it.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub struct Preset {
    /// The floor on total votes, `SearchOptions::min_total_votes`.
    pub floor: Floor,
    /// `SearchOptions::min_best_votes`.
    pub min_best_votes: u32,
    /// `SearchOptions::fanout`; `None` lets every posting vote.
    pub fanout: Option<usize>,
    /// `SearchOptions::offset_tolerance`.
    pub offset_tolerance: u32,
    /// `SearchOptions::min_noise_bins`.
    pub min_noise_bins: usize,
    /// Times kept per query hash; `None` keeps all.
    pub max_times: Option<usize>,
    /// `SearchOptions::near_bins`: report the votes within this many bins
    /// of each candidate's best Δ; `None` reports nothing.
    pub near_bins: Option<u32>,
    /// `SearchOptions::second_peak`: report each candidate's second peak.
    pub second_peak: bool,
    /// The p99 the preset's searches are to have, arrival to answer. Nothing
    /// in the search depends on it: `/metrics` says it, and counts the
    /// requests that took longer, for an alert. A request cannot set it.
    pub target: Option<Duration>,
}

impl Default for Preset {
    /// The library's defaults, a floor of `vote_floor(rows, 16, 0.02)` and 64
    /// times per query hash.
    fn default() -> Self {
        let library = SearchOptions::default();
        Self {
            floor: Floor::PerRow {
                base: FLOOR_BASE,
                density: FLOOR_DENSITY,
            },
            min_best_votes: library.min_best_votes,
            fanout: library.fanout,
            offset_tolerance: library.offset_tolerance,
            min_noise_bins: library.min_noise_bins,
            max_times: Some(64),
            near_bins: library.near_bins,
            second_peak: library.second_peak,
            target: None,
        }
    }
}

/// Search options as a configuration file or a request names them, each
/// optional: an option not named keeps the value it had. A count of 0 for
/// `fanout` or `max_times` means no limit.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Settings {
    /// A fixed floor on total votes; excludes `floor_base` and
    /// `floor_density`.
    pub(crate) min_total_votes: Option<u32>,
    /// The fewest votes of a floor proportional to the query.
    pub(crate) floor_base: Option<u32>,
    /// The votes per query row of a floor proportional to the query.
    pub(crate) floor_density: Option<f64>,
    pub(crate) min_best_votes: Option<u32>,
    pub(crate) fanout: Option<usize>,
    pub(crate) offset_tolerance: Option<u32>,
    pub(crate) min_noise_bins: Option<usize>,
    pub(crate) max_times: Option<usize>,
    pub(crate) near_bins: Option<u32>,
    pub(crate) second_peak: Option<bool>,
    /// The p99 target of the preset's searches, in milliseconds (the file
    /// only: a request does not set it).
    pub(crate) target_ms: Option<u64>,
}

impl Preset {
    /// The preset that has the options `settings` names and the defaults
    /// for the rest.
    pub(crate) fn from_settings(settings: &Settings) -> Result<Self, String> {
        if settings.min_total_votes.is_some()
            && (settings.floor_base.is_some() || settings.floor_density.is_some())
        {
            return Err(
                "min_total_votes and floor_base or floor_density are two ways to set the floor: use one"
                    .into(),
            );
        }
        if let Some(density) = settings.floor_density
            && !(density.is_finite() && density >= 0.0)
        {
            return Err(format!(
                "floor_density is votes per query row, not negative or infinite: {density}"
            ));
        }
        if let Some(ms) = settings.target_ms
            && !(1..=MAX_TARGET_MS).contains(&ms)
        {
            return Err(format!(
                "target_ms is the p99 the preset's searches are to have, 1 to {MAX_TARGET_MS} milliseconds: {ms}"
            ));
        }
        let mut preset = Self::default();
        preset.apply(settings);
        preset.target = settings.target_ms.map(Duration::from_millis);
        Ok(preset)
    }

    /// Replace the options `settings` names.
    pub(crate) fn apply(&mut self, settings: &Settings) {
        if let Some(votes) = settings.min_total_votes {
            self.floor = Floor::Fixed(votes);
        } else if settings.floor_base.is_some() || settings.floor_density.is_some() {
            // Naming one of the two keeps the other as it was, or as the
            // default has it where the floor was fixed.
            let (base, density) = match self.floor {
                Floor::PerRow { base, density } => (base, density),
                Floor::Fixed(_) => (FLOOR_BASE, FLOOR_DENSITY),
            };
            self.floor = Floor::PerRow {
                base: settings.floor_base.unwrap_or(base),
                density: settings.floor_density.unwrap_or(density),
            };
        }
        if let Some(votes) = settings.min_best_votes {
            self.min_best_votes = votes;
        }
        if let Some(fanout) = settings.fanout {
            self.fanout = (fanout > 0).then_some(fanout);
        }
        if let Some(tolerance) = settings.offset_tolerance {
            self.offset_tolerance = tolerance;
        }
        if let Some(bins) = settings.min_noise_bins {
            self.min_noise_bins = bins;
        }
        if let Some(times) = settings.max_times {
            self.max_times = (times > 0).then_some(times);
        }
        if let Some(bins) = settings.near_bins {
            self.near_bins = Some(bins);
        }
        if let Some(second) = settings.second_peak {
            self.second_peak = second;
        }
    }

    /// The options of a search over a query of `rows` rows, with the
    /// floor raised to `min_floor`.
    pub(crate) fn options(&self, rows: usize, min_floor: u32, max_votes: usize) -> SearchOptions {
        let mut options = SearchOptions::default();
        options.max_votes = max_votes;
        options.min_total_votes = match self.floor {
            Floor::Fixed(votes) => votes,
            Floor::PerRow { base, density } => vote_floor(rows, base, density),
        }
        .max(min_floor);
        options.min_best_votes = self.min_best_votes;
        options.fanout = self.fanout;
        options.offset_tolerance = self.offset_tolerance;
        options.min_noise_bins = self.min_noise_bins;
        options.near_bins = self.near_bins;
        options.second_peak = self.second_peak;
        options
    }
}

/// The presets of a server and which one a request without a name gets.
#[derive(Clone, Debug)]
pub struct Presets {
    /// By name.
    list: Vec<(String, Preset)>,
    /// Index of the default in `list`.
    default: usize,
}

impl Default for Presets {
    /// One preset, named `default`, with [`Preset::default`]'s options.
    fn default() -> Self {
        Self {
            list: vec![(DEFAULT_PRESET.to_owned(), Preset::default())],
            default: 0,
        }
    }
}

impl Presets {
    /// The preset called `name`, with its name as the configuration gave
    /// it.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<(&str, &Preset)> {
        self.list
            .iter()
            .find(|(preset, _)| preset == name)
            .map(|(name, preset)| (name.as_str(), preset))
    }

    /// The preset a search that names none runs with.
    #[must_use]
    pub fn default_preset(&self) -> (&str, &Preset) {
        let (name, preset) = &self.list[self.default];
        (name.as_str(), preset)
    }

    /// The names of the presets, in order.
    pub fn names(&self) -> impl ExactSizeIterator<Item = &str> {
        self.list.iter().map(|(name, _)| name.as_str())
    }

    /// The presets with their names, in order: the order of
    /// [`Presets::index_of`].
    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &Preset)> {
        self.list
            .iter()
            .map(|(name, preset)| (name.as_str(), preset))
    }

    /// The place of the preset called `name` in [`Presets::iter`].
    #[must_use]
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.list.iter().position(|(preset, _)| preset == name)
    }

    /// The place of the default preset in [`Presets::iter`].
    #[must_use]
    pub fn default_index(&self) -> usize {
        self.default
    }

    /// The presets `named` defines, besides the built-in `default` unless
    /// one of them has that name; every problem found, not the first.
    pub(crate) fn from_settings(named: &BTreeMap<String, Settings>) -> Result<Self, Vec<String>> {
        let mut errors = Vec::new();
        let mut all = BTreeMap::from([(DEFAULT_PRESET.to_owned(), Preset::default())]);
        for (name, settings) in named {
            if !valid_name(name) {
                errors.push(format!(
                    "presets.{name}: a preset's name is 1 to 64 letters, digits, - or _"
                ));
                continue;
            }
            match Preset::from_settings(settings) {
                Ok(preset) => {
                    all.insert(name.clone(), preset);
                }
                Err(e) => errors.push(format!("presets.{name}: {e}")),
            }
        }
        if !errors.is_empty() {
            return Err(errors);
        }
        let list: Vec<(String, Preset)> = all.into_iter().collect();
        let default = list
            .iter()
            .position(|(name, _)| name == DEFAULT_PRESET)
            .expect("the default preset is always there");
        Ok(Self { list, default })
    }

    /// Make `name` the preset of searches that name none.
    pub(crate) fn set_default(&mut self, name: &str) -> Result<(), String> {
        match self.list.iter().position(|(preset, _)| preset == name) {
            Some(at) => {
                self.default = at;
                Ok(())
            }
            None => Err(format!(
                "the default preset {name:?} is not defined (the presets are {})",
                self.names().collect::<Vec<_>>().join(", ")
            )),
        }
    }
}

fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(text: &str) -> Settings {
        toml::from_str(text).expect("settings")
    }

    #[test]
    fn the_default_preset_searches_as_the_server_always_did() {
        let options = Preset::default().options(4_200, 2, 1 << 26);
        let mut want = SearchOptions::default();
        want.min_total_votes = 84;
        assert_eq!(options, want);
        // A short query gets the base; the server's minimum raises a lower one.
        assert_eq!(
            Preset::default().options(100, 2, 1 << 26).min_total_votes,
            16
        );
        let low = Preset::from_settings(&settings("min_total_votes = 0")).unwrap();
        assert_eq!(low.options(100, 2, 1 << 26).min_total_votes, 2);
    }

    #[test]
    fn a_preset_names_some_options_and_keeps_the_defaults_for_the_rest() {
        let preset = Preset::from_settings(&settings(
            "min_total_votes = 24\nmin_best_votes = 16\nfanout = 0\nmax_times = 0\noffset_tolerance = 3\nmin_noise_bins = 5",
        ))
        .unwrap();
        assert_eq!(preset.floor, Floor::Fixed(24));
        assert_eq!(preset.fanout, None);
        assert_eq!(preset.max_times, None);
        let options = preset.options(10_000, 2, 99);
        assert_eq!(
            (
                options.min_total_votes,
                options.min_best_votes,
                options.fanout,
                options.offset_tolerance,
                options.min_noise_bins,
                options.max_votes
            ),
            (24, 16, None, 3, 5, 99)
        );
        let some = Preset::from_settings(&settings("floor_density = 0.05")).unwrap();
        assert_eq!(
            some.floor,
            Floor::PerRow {
                base: 16,
                density: 0.05
            }
        );
        assert_eq!(some.fanout, Some(64));
    }

    #[test]
    fn a_request_overrides_the_preset_option_by_option() {
        let mut preset = Preset::from_settings(&settings("floor_base = 30")).unwrap();
        preset.apply(&settings("min_best_votes = 9\nfanout = 8"));
        assert_eq!((preset.min_best_votes, preset.fanout), (9, Some(8)));
        assert_eq!(
            preset.floor,
            Floor::PerRow {
                base: 30,
                density: 0.02
            }
        );
        preset.apply(&settings("min_total_votes = 50"));
        assert_eq!(preset.floor, Floor::Fixed(50));
    }

    #[test]
    fn a_preset_that_contradicts_itself_is_refused() {
        for text in [
            "min_total_votes = 5\nfloor_base = 3",
            "min_total_votes = 5\nfloor_density = 0.1",
            "floor_density = -1.0",
            "floor_density = inf",
            "floor_density = nan",
        ] {
            assert!(Preset::from_settings(&settings(text)).is_err(), "{text}");
        }
    }

    #[test]
    fn presets_are_found_by_name_and_one_is_the_default() {
        let named: BTreeMap<String, Settings> =
            toml::from_str("[strict]\nmin_best_votes = 16\n[loose]\nmin_total_votes = 8\n")
                .unwrap();
        let mut presets = Presets::from_settings(&named).unwrap();
        assert_eq!(
            presets.names().collect::<Vec<_>>(),
            ["default", "loose", "strict"]
        );
        assert_eq!(presets.default_preset().0, "default");
        presets.set_default("strict").unwrap();
        assert_eq!(presets.default_preset().1.min_best_votes, 16);
        assert_eq!(presets.get("loose").unwrap().0, "loose");
        assert!(presets.get("Loose").is_none());
        let err = presets.set_default("nope").unwrap_err();
        assert!(err.contains("default, loose, strict"), "{err}");
        // A preset called default replaces the built-in one.
        let named: BTreeMap<String, Settings> =
            toml::from_str("[default]\nmax_times = 8\n").unwrap();
        let presets = Presets::from_settings(&named).unwrap();
        assert_eq!(presets.names().len(), 1);
        assert_eq!(presets.default_preset().1.max_times, Some(8));
    }

    #[test]
    fn a_preset_may_have_a_target_a_request_cannot_set() {
        let strict = Preset::from_settings(&settings("target_ms = 50")).unwrap();
        assert_eq!(strict.target, Some(Duration::from_millis(50)));
        assert_eq!(Preset::default().target, None);
        // A request's options are the preset's with its own on top, and keep the target.
        let mut asked = strict;
        asked.apply(&settings("fanout = 3"));
        assert_eq!(asked.target, Some(Duration::from_millis(50)));
        for text in ["target_ms = 0", "target_ms = 60001"] {
            let error = Preset::from_settings(&settings(text)).unwrap_err();
            assert!(error.contains("target_ms"), "{error}");
        }
        let named: BTreeMap<String, Settings> = toml::from_str("[b]\n[a]\n").unwrap();
        let presets = Presets::from_settings(&named).unwrap();
        assert_eq!(
            presets.iter().map(|(name, _)| name).collect::<Vec<_>>(),
            ["a", "b", "default"]
        );
        assert_eq!(presets.index_of("b"), Some(1));
        assert_eq!(presets.default_index(), 2);
        assert_eq!(presets.index_of("nope"), None);
    }

    #[test]
    fn every_problem_with_the_presets_is_reported() {
        let named: BTreeMap<String, Settings> = toml::from_str(
            "[\"a b\"]\nfanout = 1\n[bad]\nmin_total_votes = 1\nfloor_base = 1\n[\"\"]\nfanout = 1\n",
        )
        .unwrap();
        let errors = Presets::from_settings(&named).unwrap_err();
        assert_eq!(errors.len(), 3, "{errors:?}");
    }
}
