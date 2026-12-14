import { useMemo, useState } from 'react';
import { OTHER_TYPE, TOTAL_TYPE } from '@eventpulse/realtime-protocol';
import { useAppSelector } from '../../app/hooks';
import { useRealtimeSubscription } from '../realtime/useRealtimeSubscription';
import { ColorBook, OTHER_COLOR, TOTAL_COLOR } from './colorBook';
import { FreshnessPanel } from './FreshnessPanel';
import { KpiCards } from './KpiCards';
import { WhatChanged } from './WhatChanged';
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
    <>
      <KpiCards />
      {/* the chart full width (a time series reads better wide); below it the table and the freshness figures side by
          side. Narrower than xl, everything stacks in the same order. */}
      <div className="mt-4 grid items-start gap-4 xl:grid-cols-[minmax(0,1fr)_22rem]">
        <div className="min-w-0 xl:col-span-2">
          <ThroughputPanel colors={colors} />
        </div>
        <div className="min-w-0">
          <TopTypesTable colors={colors} />
        </div>
        <aside className="flex flex-col gap-4">
          <WhatChanged colors={colors} />
          <FreshnessPanel />
        </aside>
      </div>
    </>
  );
}
