import { useMemo, useState } from 'react';
import { OTHER_TYPE, TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import { useAppSelector } from '../../app/hooks';
import { useRealtimeSubscription } from '../realtime/useRealtimeSubscription';
import { ColorBook, OTHER_COLOR, TOTAL_COLOR } from './colorBook';
import { FreshnessPanel } from './FreshnessPanel';
import { OVERVIEW_TOP, OVERVIEW_TOTAL } from './specs';
import { ThroughputPanel } from './ThroughputPanel';
import { TopTypesTable } from './TopTypesTable';

// The Overview (S9-F7): live throughput by event type, the busiest types and how fresh the data is.

/** The Overview's subscriptions and its colours: one per type for the chart, the legend and the table, kept across
 *  rank changes (colorBook.ts). Video mode uses the same. */
export function useOverviewData(): ReadonlyMap<string, string> {
  useRealtimeSubscription(OVERVIEW_TOP);
  useRealtimeSubscription(OVERVIEW_TOTAL);
  const [book] = useState(() => new ColorBook());
  const top = useAppSelector((s) => s.series.subs[OVERVIEW_TOP.id]?.top);
  return useMemo(() => {
    const m = new Map(book.assign(top ?? []));
    m.set(OTHER_TYPE, OTHER_COLOR);
    m.set(TOTAL_TYPE, TOTAL_COLOR);
    return m;
  }, [book, top]);
}

export function Overview() {
  const colors = useOverviewData();

  return (
    <div className="mt-6 grid gap-6 xl:grid-cols-[1fr_20rem]">
      <div className="flex min-w-0 flex-col gap-6">
        <ThroughputPanel colors={colors} />
        <TopTypesTable colors={colors} />
      </div>
      <aside className="flex flex-col gap-6">
        <FreshnessPanel />
      </aside>
    </div>
  );
}
