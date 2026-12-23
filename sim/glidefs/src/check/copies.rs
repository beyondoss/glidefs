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
    /// The volume it was cut from; `None` for a blessed image.
    of: Option<Vol>,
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
        Rc::new(Cut { answered: now, of: Some(of), pages: pages.iter().map(|(p, c)| (*p, cell(c))).collect(), rot, origin: origin.cloned() })
    }

    /// A base blessed from an image that holds `pages`, answered at `now`: every other page reads zeros.
    pub fn image(pages: impl Iterator<Item = u32>, now: Time) -> Rc<Cut> {
        let value = BTreeSet::from([Page::Written(crate::history::IMAGE)]);
        let cell = || Rc::new(RefCell::new(Cell { cut: value.clone(), values: value.clone() }));
        Rc::new(Cut { answered: now, of: None, pages: pages.map(|p| (p, cell())).collect(), rot: BTreeSet::new(), origin: None })
    }

    /// Whether two copies may hold the same pages. A page whose value the history leaves open (a write that raced the cut) is held against
    /// neither (seed 97973).
    pub fn may_equal(&self, other: &Cut) -> bool {
        let zero = BTreeSet::from([Page::Zero]);
        let at = |c: &Cut, page| c.cell(page).map_or_else(|| zero.clone(), |c| c.borrow().values.clone());
        self.named().union(&other.named()).all(|&page| !at(self, page).is_disjoint(&at(other, page)))
    }

    fn named(&self) -> BTreeSet<u32> {
        let mut pages: BTreeSet<u32> = self.pages.keys().copied().collect();
        if let Some(origin) = &self.origin {
            pages.extend(origin.named());
        }
        pages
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

    /// This copy or `other`, for a volume that may have been made from either. Its cells are its own, as those of `or_blank`.
    pub fn either(&self, other: &Cut) -> Rc<Cut> {
        let zero = BTreeSet::from([Page::Zero]);
        let at = |c: &Cut, page| c.cell(page).map_or_else(|| (zero.clone(), zero.clone()), |c| (c.borrow().values.clone(), c.borrow().cut.clone()));
        let cell = |page| {
            let ((a, was_a), (b, was_b)) = (at(self, page), at(other, page));
            Rc::new(RefCell::new(Cell { values: &a | &b, cut: &was_a | &was_b }))
        };
        let pages: BTreeMap<_, _> = self.named().union(&other.named()).map(|&page| (page, cell(page))).collect();
        let rot = pages.keys().copied().filter(|&page| self.rotten(page) || other.rotten(page)).collect();
        Rc::new(Cut { answered: self.answered.max(other.answered), of: None, pages, rot, origin: None })
    }

    /// Whether what `vol` holds is in this copy's ancestry.
    pub fn descends(&self, vol: Vol) -> bool {
        self.of == Some(vol) || self.origin.as_ref().is_some_and(|o| o.descends(vol))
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
