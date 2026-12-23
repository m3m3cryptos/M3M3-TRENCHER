import type { ActivityView, EventView } from './model';

export const ALL = 'ALL';

/** Filter chips: the payload's own list (ALL first), else the categories actually present. */
export function filterOptions(view: ActivityView): string[] {
  const fromEvents = [...new Set((view.events ?? []).map((e) => e.category).filter((c): c is string => c !== null))];
  const base = view.filters && view.filters.length > 0 ? view.filters : [ALL, ...fromEvents];
  const upper = base.map((f) => f.toUpperCase());
  const extra = fromEvents.filter((c) => !upper.includes(c));
  return [ALL, ...upper.filter((f) => f !== ALL), ...extra];
}

export function countByCategory(events: EventView[]): Record<string, number> {
  const counts: Record<string, number> = { [ALL]: events.length };
  for (const event of events) {
    const key = event.category ?? 'UNCATEGORISED';
    counts[key] = (counts[key] ?? 0) + 1;
  }
  return counts;
}

export function applyFilter(events: EventView[], filter: string): EventView[] {
  return filter === ALL ? events : events.filter((e) => e.category === filter);
}
