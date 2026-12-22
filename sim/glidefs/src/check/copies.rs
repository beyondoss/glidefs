//! A snapshot, and a fork of a live volume, hold for each page a value the volume had at some moment between the request and its answer, and
//! hold it for ever. A copy is therefore a set of values per page, fixed when it is answered, and shared by everything made from it: the first
//! read through any fork settles the page for all of them.
use super::content::{Content, Time};
use crate::history::Page;
use crate::plan::Vol;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

#[derive(Debug)]
pub struct Cell {
    /// What the page may hold: one value once a fork has read it.
    pub values: BTreeSet<Page>,
    /// What it could hold when it was cut.
    pub cut: BTreeSet<Page>,
}

#[derive(Debug)]
pub struct Cut {
    /// Nothing written after this can be in the copy.
    pub answered: Time,
    /// The volume it was cut from.
    of: Vol,
    pages: BTreeMap<u32, Rc<RefCell<Cell>>>,
    /// The pages of it whose flipped bits may have been uploaded before it was cut.
    rot: BTreeSet<u32>,
    /// Where the pages the volume never touched come from.
    origin: Option<Rc<Cut>>,
}

impl Cut {
    /// Copy volume `of` with these `pages`, itself made from `origin`, for a request sent at `sent` and answered at `now`.
    pub fn of(of: Vol, pages: &BTreeMap<u32, Content>, rot: BTreeSet<u32>, origin: Option<&Rc<Cut>>, sent: Time, now: Time) -> Rc<Cut> {
        let cell = |c: &Content| {
            let values = c.cut(sent);
            Rc::new(RefCell::new(Cell { cut: values.clone(), values }))
        };
        Rc::new(Cut { answered: now, of, pages: pages.iter().map(|(p, c)| (*p, cell(c))).collect(), rot, origin: origin.cloned() })
    }

    /// `self` also holds what the source held at each of `had`: moments of the same request, whose values something has since removed. A page
    /// untouched then was zeros.
    pub fn or(self: Rc<Cut>, had: &[Rc<Cut>]) -> Rc<Cut> {
        for (page, cell) in &self.pages {
            let mut cell = cell.borrow_mut();
            for then in had {
                let values = then.cell(*page).map_or_else(|| BTreeSet::from([Page::Zero]), |c| c.borrow().values.clone());
                cell.cut.extend(&values);
                cell.values.extend(&values);
            }
        }
        self
    }

    /// This copy, or a blank volume. Its cells are its own: a snapshot's other forks are still copies for certain.
    pub fn or_blank(&self) -> Rc<Cut> {
        let zero = BTreeSet::from([Page::Zero]);
        let cell = |c: &Rc<RefCell<Cell>>| {
            let c = c.borrow();
            Rc::new(RefCell::new(Cell { values: &c.values | &zero, cut: &c.cut | &zero }))
        };
        let pages = self.pages.iter().map(|(p, c)| (*p, cell(c))).collect();
        let origin = self.origin.as_ref().map(|o| o.or_blank());
        Rc::new(Cut { answered: self.answered, of: self.of, pages, rot: self.rot.clone(), origin })
    }

    /// Whether what `vol` holds is in this copy's ancestry.
    pub fn descends(&self, vol: Vol) -> bool {
        self.of == vol || self.origin.as_ref().is_some_and(|o| o.descends(vol))
    }

    /// Whether the page's bytes in this copy may carry a flipped bit, its own or an ancestor's.
    pub fn rotten(&self, page: u32) -> bool {
        self.rot.contains(&page) || self.origin.as_ref().is_some_and(|o| o.rotten(page))
    }

    /// The page's cell; `None` for a page nobody ever wrote.
    pub fn cell(&self, page: u32) -> Option<Rc<RefCell<Cell>>> {
        self.pages.get(&page).cloned().or_else(|| self.origin.as_ref()?.cell(page))
    }
}
