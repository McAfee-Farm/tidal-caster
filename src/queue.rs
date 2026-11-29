//! A window onto the play queue, which lives at TIDAL's queue server: the current item and
//! up to 20 items either side. Moving through it reports when an edge is near, so that the
//! next window can be loaded before it is needed.

use serde_json::{Value, json};

/// Fewer items than this towards an edge that is not the queue's own: load a new window.
const PREFETCH_THRESHOLD: usize = 5;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Repeat {
    Off,
    All,
    One,
}

impl Repeat {
    pub fn from_name(name: &str) -> Self {
        match name {
            "ALL" => Self::All,
            "ONE" => Self::One,
            _ => Self::Off,
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::All => "ALL",
            Self::One => "ONE",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Report {
    Ok,
    /// Moved, and an edge of the window is near.
    OkPrefetch,
    /// The target is outside this window: load another and try again.
    Exhausted,
    Begin,
    End,
    NotFound,
    NotLoaded,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Item {
    pub item_id: String,
    pub media_id: String,
    /// A one-shot item ("play next"): removed from the queue once it has been played.
    pub active: bool,
    /// The item as the app wants to see it in notifyMediaChanged.
    pub media: Value,
}

impl Item {
    /// From `mediaInfo` as the app sends it.
    pub fn from_app(media: &Value) -> Self {
        Self {
            item_id: media["itemId"].as_str().unwrap_or("").to_owned(),
            media_id: media["mediaId"].as_str().unwrap_or("").to_owned(),
            active: false,
            media: media.clone(),
        }
    }

    /// From an item of the queue server's window.
    pub fn from_cloud(item: &Value) -> Self {
        let string = |v: &Value| v.as_str().unwrap_or("").to_owned();
        let display = &item["display_info"];
        let mut metadata = json!({"title": string(&display["title"])});
        if display["artists"].as_array().is_some_and(|a| !a.is_empty()) {
            metadata["artists"] = display["artists"].clone();
        }
        if !string(&display["album_title"]).is_empty() {
            metadata["albumTitle"] = display["album_title"].clone();
        }
        if let Some(duration) = display["duration_ms"].as_u64().filter(|d| *d != 0) {
            metadata["duration"] = json!(duration);
        }
        let mut images = serde_json::Map::new();
        for size in ["low", "medium", "high"] {
            let image = &display["images"][size];
            if let Some(url) = image["url"].as_str().filter(|u| !u.is_empty()) {
                let mut out = json!({"url": url});
                for side in ["width", "height"] {
                    if image[side].as_u64().is_some_and(|n| n != 0) {
                        out[side] = image[side].clone();
                    }
                }
                images.insert(size.to_owned(), out);
            }
        }
        if !images.is_empty() {
            metadata["images"] = Value::Object(images);
        }
        let mut media = json!({"mediaType": if item["type"] == "video" { 1 } else { 0 }, "metadata": metadata});
        for (to, from) in [("itemId", "id"), ("mediaId", "media_id"), ("srcUrl", "src_url")] {
            if !string(&item[from]).is_empty() {
                media[to] = item[from].clone();
            }
        }
        let active = &item["properties"]["active"];
        Self {
            item_id: string(&item["id"]),
            media_id: string(&item["media_id"]),
            active: active == "true" || active == true,
            media,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Window {
    pub queue_id: String,
    pub repeat: Repeat,
    pub shuffled: bool,
    pub max_before: u32,
    pub max_after: u32,
    pub current: Item,
    /// The queue server has taken a change of order that this window is being loaded for.
    pub items_changed: bool,
    loaded: bool,
    items: Vec<Item>,
    /// Items before and after the current one.
    before: usize,
    after: usize,
    has_begin: bool,
    has_end: bool,
}

impl Window {
    pub fn new(queue_id: String, repeat: Repeat, shuffled: bool, max_before: u32, max_after: u32, current: Item) -> Self {
        Self {
            queue_id,
            repeat,
            shuffled,
            max_before,
            max_after,
            current,
            items_changed: false,
            loaded: false,
            items: Vec::new(),
            before: 0,
            after: 0,
            has_begin: false,
            has_end: false,
        }
    }

    /// An empty window on the same queue, around `current` or this window's current item.
    pub fn successor(&self, current: Option<Item>) -> Self {
        Self::new(
            self.queue_id.clone(),
            self.repeat,
            self.shuffled,
            self.max_before,
            self.max_after,
            current.unwrap_or_else(|| self.current.clone()),
        )
    }

    pub fn info(&self) -> Value {
        json!({"queueId": self.queue_id, "repeatMode": self.repeat.name(), "shuffled": self.shuffled,
            "maxBeforeSize": self.max_before, "maxAfterSize": self.max_after})
    }

    pub fn store(&mut self, items: Vec<Item>, has_begin: bool, has_end: bool) {
        self.items = items;
        self.has_begin = has_begin;
        self.has_end = has_end;
        let found = self
            .items
            .iter()
            .position(|i| i.item_id == self.current.item_id)
            .or_else(|| self.items.iter().position(|i| !i.media_id.is_empty() && i.media_id == self.current.media_id));
        let Some(mut index) = found else {
            return tracing::error!(item = %self.current.item_id, "the current item is not in the window that was loaded");
        };
        if self.repeat == Repeat::One {
            // The window then holds the one item over and over; stand in the middle.
            index = (index + self.items.len() / 2).min(self.items.len() - 1);
        }
        self.before = index;
        self.after = self.items.len() - index - 1;
        self.current = self.items[index].clone();
        self.loaded = true;
    }

    pub fn previous(&mut self) -> (Option<Item>, Report) {
        if !self.loaded {
            return (None, Report::NotLoaded);
        }
        if self.before == 0 {
            return (None, if self.has_begin { Report::Begin } else { Report::Exhausted });
        }
        self.before -= 1;
        self.after += 1;
        self.current = self.items[self.before].clone();
        let near = self.before < PREFETCH_THRESHOLD && !self.has_begin;
        (Some(self.current.clone()), if near { Report::OkPrefetch } else { Report::Ok })
    }

    /// The item, the report, and whether a played one-shot item is to be deleted from the
    /// queue at the server.
    pub fn next(&mut self) -> (Option<Item>, Report, bool) {
        if !self.loaded {
            return (None, Report::NotLoaded, false);
        }
        let drop_current = self.current.active && self.repeat != Repeat::One && self.before < self.items.len();
        if drop_current {
            // The item after it then stands at the same index.
            self.items.remove(self.before);
        }
        if self.after == 0 {
            return (None, if self.has_end { Report::End } else { Report::Exhausted }, drop_current);
        }
        if !drop_current {
            self.before += 1;
        }
        self.after -= 1;
        self.current = self.items[self.before].clone();
        let near = self.after < PREFETCH_THRESHOLD && !self.has_end;
        (Some(self.current.clone()), if near { Report::OkPrefetch } else { Report::Ok }, drop_current)
    }

    /// Whether the item is in the window (and is now current), the report, and whether
    /// one-shot items before it are to be deleted at the server.
    pub fn select(&mut self, item_id: &str) -> (bool, Report, bool) {
        if !self.loaded {
            return (false, Report::NotLoaded, false);
        }
        let Some(index) = self.items.iter().position(|i| i.item_id == item_id) else {
            return (false, Report::NotFound, false);
        };
        self.current = self.items[index].clone();
        self.after = self.items.len() - index - 1;
        let mut passed = self.items.split_off(index);
        let had = self.items.len();
        self.items.retain(|i| !i.active);
        let removed = self.items.len() != had;
        self.before = self.items.len();
        self.items.append(&mut passed);
        let near = (self.after < PREFETCH_THRESHOLD && !self.has_end) || (self.before < PREFETCH_THRESHOLD && !self.has_begin);
        (true, if near { Report::OkPrefetch } else { Report::Ok }, removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(n: u32, active: bool) -> Item {
        Item::from_cloud(&json!({"id": format!("i{n}"), "media_id": format!("m{n}"), "type": "track",
            "properties": {"active": if active { "true" } else { "false" }},
            "display_info": {"title": format!("T{n}"), "duration_ms": 1000}}))
    }

    fn window(count: u32, current: u32, has_begin: bool, has_end: bool) -> Window {
        let mut w = Window::new("Q".into(), Repeat::Off, false, 20, 20, Item::from_app(&json!({"itemId": format!("i{current}")})));
        w.store((1..=count).map(|n| item(n, false)).collect(), has_begin, has_end);
        w
    }

    #[test]
    fn a_cloud_item_becomes_media_info_for_the_app() {
        let converted = Item::from_cloud(&json!({"id": "i1", "media_id": "m1", "type": "track",
            "properties": {"active": "true", "original_order": "3"},
            "display_info": {"title": "Song", "artists": ["A", "B"], "album_title": "Album", "duration_ms": 215000,
                "images": {"high": {"url": "https://img/h.jpg", "width": 1280, "height": 1280}, "low": {"url": ""}}}}));
        assert!(converted.active);
        assert_eq!(
            converted.media,
            json!({"itemId": "i1", "mediaId": "m1", "mediaType": 0, "metadata": {"title": "Song", "artists": ["A", "B"],
                "albumTitle": "Album", "duration": 215000,
                "images": {"high": {"url": "https://img/h.jpg", "width": 1280, "height": 1280}}}})
        );
    }

    #[test]
    fn nothing_moves_before_the_window_is_loaded() {
        let mut w = Window::new("Q".into(), Repeat::Off, false, 20, 20, item(1, false));
        assert_eq!(w.next().1, Report::NotLoaded);
        assert_eq!(w.previous().1, Report::NotLoaded);
        w.store(vec![item(7, false)], true, true);
        assert_eq!(w.next().1, Report::NotLoaded, "the current item was not among those loaded");
    }

    #[test]
    fn moves_and_reports_the_ends_of_the_queue() {
        let mut w = window(3, 2, true, true);
        assert_eq!(w.next().0.unwrap().item_id, "i3");
        assert_eq!(w.next(), (None, Report::End, false));
        assert_eq!(w.previous().0.unwrap().item_id, "i2");
        assert_eq!(w.previous().0.unwrap().item_id, "i1");
        assert_eq!(w.previous(), (None, Report::Begin));
        assert_eq!(w.current.item_id, "i1");
    }

    #[test]
    fn asks_for_another_window_near_an_edge_that_is_not_the_end() {
        let mut w = window(12, 6, false, false);
        assert_eq!(w.next().1, Report::Ok, "five left after item 7");
        assert_eq!(w.next().1, Report::OkPrefetch);
        for _ in 0..4 {
            assert_eq!(w.next().1, Report::OkPrefetch);
        }
        assert_eq!(w.next(), (None, Report::Exhausted, false));
        let mut w = window(12, 6, false, false);
        assert_eq!(w.previous().1, Report::OkPrefetch, "four left before item 5");
    }

    #[test]
    fn the_current_item_is_found_by_media_id_when_its_item_id_is_unknown() {
        let mut w = Window::new("Q".into(), Repeat::Off, false, 20, 20, Item::from_app(&json!({"itemId": "?", "mediaId": "m2"})));
        w.store((1..=3).map(|n| item(n, false)).collect(), true, true);
        assert_eq!(w.current.item_id, "i2");
    }

    #[test]
    fn a_one_shot_item_is_removed_once_played() {
        let mut w = Window::new("Q".into(), Repeat::Off, false, 20, 20, Item::from_app(&json!({"itemId": "i2"})));
        w.store(vec![item(1, false), item(2, true), item(3, false)], true, true);
        let (next, report, delete) = w.next();
        assert_eq!((next.unwrap().item_id.as_str(), report, delete), ("i3", Report::Ok, true));
        assert_eq!(w.previous().0.unwrap().item_id, "i1", "item 2 is gone");
    }

    #[test]
    fn select_jumps_within_the_window_and_drops_one_shot_items_passed() {
        let mut w = Window::new("Q".into(), Repeat::Off, false, 20, 20, Item::from_app(&json!({"itemId": "i1"})));
        w.store(vec![item(1, false), item(2, true), item(3, false), item(4, false)], true, true);
        assert_eq!(w.select("i9"), (false, Report::NotFound, false));
        assert_eq!(w.select("i3"), (true, Report::Ok, true));
        assert_eq!(w.current.item_id, "i3");
        assert_eq!(w.next().0.unwrap().item_id, "i4");
        assert_eq!(w.previous().0.unwrap().item_id, "i3");
        assert_eq!(w.previous().0.unwrap().item_id, "i1");
    }

    #[test]
    fn repeat_one_stands_in_the_middle_of_the_repeated_items() {
        let mut w = Window::new("Q".into(), Repeat::One, false, 20, 20, Item::from_app(&json!({"itemId": "i1"})));
        w.store(vec![item(1, false); 9], false, false);
        assert_eq!(w.next().0.unwrap().item_id, "i1");
        assert_eq!(w.previous().0.unwrap().item_id, "i1");
    }
}
