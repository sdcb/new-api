/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
import { useQuery } from '@tanstack/react-query'
import { useState } from 'react'
import { useTranslation } from 'react-i18next'
import {
  LineChart,
  Line,
  Tooltip,
  Legend,
  ResponsiveContainer,
  XAxis,
  YAxis,
  CartesianGrid,
} from 'recharts'

import { StaticDataTable } from '@/components/data-table'
import { SectionPageLayout } from '@/components/layout'
import { Button } from '@/components/ui/button'
import { NativeSelect, NativeSelectOption } from '@/components/ui/native-select'
import { Tabs, TabsList, TabsTrigger, TabsContent } from '@/components/ui/tabs'
import { toIntlLocale } from '@/i18n/languages'
import { api } from '@/lib/api'
import { formatNumber } from '@/lib/format'
import { requireServerSuccess } from '@/lib/server-error-message'

type Pool = {
  name: string
  mode: string
  target: number
  limit: number
  max_queue: number
}
type Occupancy = { active: number; waiting: number; reserved: number }
type Live = {
  snapshot: Occupancy & { users: Record<string, Occupancy> }
  names: Record<string, string>
}
type Metrics = {
  peak: number | null
  waiting: number | null
  mean: number | null
  p50: number | null
  p95: number | null
  p99: number | null
  ttft: number | null
  tps: number | null
  counts: Record<string, number> | null
}
type History = {
  users: Record<string, Metrics>
  names: Record<string, string>
  points: (Metrics & { time: number })[]
  total: Metrics
}

async function fetchMonitor<T>(params: Record<string, string | number>) {
  const response = await api.get('/api/log/concurrency', { params })
  return requireServerSuccess(response.data).data as T
}

export function QueueMonitor() {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.language)
  const fmt = (n?: number | null) => formatNumber(n, locale)
  const [selected, setPool] = useState('')
  const [override, setMode] = useState('')
  const [minutes, setMinutes] = useState(60)
  const pools = useQuery({
    queryKey: ['queue-pools'],
    queryFn: () => fetchMonitor<Pool[] | null>({}),
    refetchInterval: 30000,
  })
  const policy = pools.data?.find((p) => p.name === selected) ?? pools.data?.[0]
  const pool = policy?.name ?? ''
  const mode = override || (policy?.mode === 'shadow' ? 'shadow' : 'enforce')
  const current = policy?.mode === mode
  const live = useQuery({
    queryKey: ['queue-live', pool, mode],
    queryFn: () => fetchMonitor<Live>({ pool, mode }),
    enabled: current,
    refetchInterval: 5000,
    retry: false,
  })
  const history = useQuery({
    queryKey: ['queue-history', pool, mode, minutes],
    queryFn: () => fetchMonitor<History>({ pool, mode, minutes }),
    enabled: !!pool,
    refetchInterval: 60000,
    retry: false,
  })
  const data = history.isError ? undefined : history.data
  const actual = current && !live.isError ? live.data : undefined
  const now = actual?.snapshot
  const totals = data?.total
  const outcomes = [
    ['direct', t('Immediate admission')],
    ['waited', t('Admitted after waiting')],
    ['reserved', t('Priority slots')],
    ['pool_full', t('Pool queue full')],
    ['user_full', t('User queue full')],
    ['timeout', t('Timeout')],
    ['canceled', t('Canceled')],
    ['unavailable', t('Store unavailable')],
    ['lost', t('Lease lost')],
    ...(mode === 'shadow' ? [['skipped', t('Skipped')]] : []),
  ] as const
  const charts: [string, [string, string][]][] = [
    [
      t('Target concurrency'),
      [
        ['peak', t('Peak concurrency')],
        ['waiting', t('Waiting')],
        ['target', t('Target concurrency')],
        ['limit', t('Hard concurrency limit')],
      ],
    ],
    [
      `${t('Queue wait')} (ms)`,
      [
        ['p50', 'P50'],
        ['p95', 'P95'],
        ['p99', 'P99'],
      ],
    ],
    [
      t('Status'),
      [...outcomes.slice(0, 2), ...outcomes.slice(3, 6)].map(([key, label]) => [
        `counts.${key}`,
        label,
      ]) as [string, string][],
    ],
    ...(mode === 'enforce'
      ? ([
          ['TTFT (ms)', [['ttft', 'TTFT']]],
          ['TPS (token/s)', [['tps', 'TPS']]],
        ] as [string, [string, string][]][])
      : []),
  ]
  const timeFormat = new Intl.DateTimeFormat(locale, {
    hour: '2-digit',
    minute: '2-digit',
    ...(minutes > 1440 ? { month: 'numeric', day: 'numeric' } : {}),
  })
  const points = data?.points.map((p) => ({
    ...p,
    counts: p.counts
      ? {
          direct: 0,
          waited: 0,
          user_full: 0,
          pool_full: 0,
          timeout: 0,
          ...p.counts,
        }
      : null,
    time: timeFormat.format(p.time * 1000),
  }))
  const retry = (
    <Button
      variant='outline'
      onClick={() => {
        void pools.refetch()
        if (current) void live.refetch()
        if (pool) void history.refetch()
      }}
    >
      {t('Retry')}
    </Button>
  )
  return (
    <SectionPageLayout>
      <SectionPageLayout.Title>{t('Fair concurrency')}</SectionPageLayout.Title>
      <SectionPageLayout.Content>
        <div className='space-y-4 pb-6'>
          {pools.isError && retry}
          {pools.isPending && t('Loading...')}
          {pools.isSuccess && !policy && t('No data')}
          {pools.isSuccess && policy && (
            <>
              <div className='flex flex-wrap items-center gap-2'>
                <NativeSelect
                  aria-label={t('Pool name')}
                  value={pool}
                  onChange={(e) => {
                    setPool(e.target.value)
                    setMode('')
                  }}
                >
                  {pools.data?.map((p) => (
                    <NativeSelectOption key={p.name} value={p.name}>
                      {p.name} ·{' '}
                      {
                        {
                          shadow: t('Shadow mode'),
                          off: t('Disabled'),
                          enforce: t('Enforce'),
                        }[p.mode]
                      }
                    </NativeSelectOption>
                  ))}
                </NativeSelect>
                <NativeSelect
                  aria-label={t('Mode')}
                  value={mode}
                  onChange={(e) => setMode(e.target.value)}
                >
                  <NativeSelectOption value='enforce'>
                    {t('Enforce')}
                  </NativeSelectOption>
                  <NativeSelectOption value='shadow'>
                    {t('Shadow mode')}
                  </NativeSelectOption>
                </NativeSelect>
                <NativeSelect
                  aria-label={t('Time range')}
                  value={minutes}
                  onChange={(e) => setMinutes(Number(e.target.value))}
                >
                  {[15, 60, 360, 1440, 10080].map((n, i) => (
                    <NativeSelectOption value={n} key={n}>
                      {['15 min', '1 h', '6 h', '24 h', '7 d'][i]}
                    </NativeSelectOption>
                  ))}
                </NativeSelect>
                <span className='text-muted-foreground text-xs'>
                  {t('Live every 5s · History every minute')}
                </span>
              </div>
              {mode === 'shadow' && (
                <p className='rounded-lg bg-amber-500/10 p-3 text-sm'>
                  {t('Simulation only. Requests are not blocked.')}
                </p>
              )}
              {!current && (
                <p className='text-muted-foreground text-sm'>
                  {t('History only')}
                </p>
              )}
              {(history.isError || (current && live.isError)) && (
                <div role='alert'>
                  {t('Failed to load data')} {retry}
                </div>
              )}
              {(history.isPending || (current && live.isPending)) && (
                <p>{t('Loading...')}</p>
              )}
              {data && !totals?.counts && (
                <p className='text-muted-foreground text-sm'>
                  {t('History')} · {t('No data')}
                </p>
              )}
              <Tabs defaultValue='overview' className='gap-4'>
                <TabsList>
                  {[
                    ['overview', t('Overview')],
                    ['users', t('Users')],
                    ['history', t('History')],
                  ].map(([key, label]) => (
                    <TabsTrigger key={key} value={key}>
                      {label}
                    </TabsTrigger>
                  ))}
                </TabsList>
                <TabsContent value='overview' className='space-y-4'>
                  {current && (
                    <div className='grid gap-3 sm:grid-cols-3'>
                      {[
                        [
                          t('Running'),
                          `${fmt(now?.active)} / ${fmt(policy.limit)}`,
                          `${t('Target concurrency')} ${fmt(policy.target)}`,
                        ],
                        [
                          t('Waiting'),
                          `${fmt(now?.waiting)} / ${fmt(policy.max_queue)}`,
                          t('Queue capacity'),
                        ],
                        [t('Priority slots'), fmt(now?.reserved), t('Running')],
                      ].map(([label, value, hint]) => (
                        <div className='rounded-xl border p-4' key={label}>
                          <div className='text-muted-foreground text-sm'>
                            {label}
                          </div>
                          <p className='my-1 text-2xl font-semibold tabular-nums'>
                            {value}
                          </p>
                          <small>{hint}</small>
                        </div>
                      ))}
                    </div>
                  )}
                  <div className='grid gap-3 sm:grid-cols-2'>
                    <dl className='rounded-xl border p-4'>
                      {outcomes.map(([key, label]) => (
                        <div
                          key={key}
                          className='flex justify-between gap-2 py-1 text-sm'
                        >
                          <dt>{label}</dt>
                          <dd className='font-medium tabular-nums'>
                            {fmt(
                              totals?.counts ? (totals.counts[key] ?? 0) : null
                            )}
                          </dd>
                        </div>
                      ))}
                    </dl>
                    <dl className='rounded-xl border p-4'>
                      {[
                        [t('Peak concurrency'), fmt(totals?.peak)],
                        [`${t('Waiting')} ↑`, fmt(totals?.waiting)],
                        [t('Mean wait'), `${fmt(totals?.mean)} ms`],
                        ...(['p50', 'p95', 'p99'] as const).map((k) => [
                          `${t('Queue wait')} ${k.toUpperCase()}`,
                          `${fmt(totals?.[k])} ms`,
                        ]),
                        ...(mode === 'enforce'
                          ? [
                              ['TTFT', `${fmt(totals?.ttft)} ms`],
                              ['TPS', `${fmt(totals?.tps)} token/s`],
                            ]
                          : []),
                      ].map(([label, value]) => (
                        <div
                          key={label}
                          className='flex justify-between gap-2 py-1 text-sm'
                        >
                          <dt>{label}</dt>
                          <dd className='font-medium tabular-nums'>{value}</dd>
                        </div>
                      ))}
                    </dl>
                  </div>
                </TabsContent>
                <TabsContent value='users'>
                  <QueueUsers
                    history={data}
                    live={actual}
                    shadow={mode === 'shadow'}
                  />
                </TabsContent>
                <TabsContent
                  value='history'
                  className='grid gap-4 xl:grid-cols-2'
                >
                  {totals?.counts &&
                    charts.map(([title, lines]) => (
                      <section
                        key={title}
                        className='min-w-0 rounded-xl border p-4'
                      >
                        <h3 className='mb-4 text-sm font-medium'>{title}</h3>
                        <ResponsiveContainer width='100%' height={240}>
                          <LineChart data={points}>
                            <CartesianGrid
                              vertical={false}
                              stroke='var(--border)'
                            />
                            <XAxis
                              dataKey='time'
                              minTickGap={24}
                              fontSize={11}
                            />
                            <YAxis
                              width={52}
                              tickFormatter={fmt}
                              fontSize={11}
                            />
                            <Tooltip
                              formatter={(v) => fmt(Number(v))}
                              contentStyle={{
                                background: 'var(--background)',
                                borderRadius: 8,
                              }}
                            />
                            <Legend wrapperStyle={{ fontSize: 12 }} />
                            {lines.map(([key, label], i) => (
                              <Line
                                key={key}
                                dataKey={key}
                                name={label}
                                stroke={
                                  [
                                    '#0284c7',
                                    '#d97706',
                                    '#059669',
                                    '#dc2626',
                                    '#9333ea',
                                  ][i]
                                }
                                strokeDasharray={
                                  key === 'target' || key === 'limit'
                                    ? '5 3'
                                    : undefined
                                }
                                dot={{ r: 1.5 }}
                                strokeWidth={2}
                                isAnimationActive={false}
                              />
                            ))}
                          </LineChart>
                        </ResponsiveContainer>
                      </section>
                    ))}
                </TabsContent>
              </Tabs>
            </>
          )}
        </div>
      </SectionPageLayout.Content>
    </SectionPageLayout>
  )
}

function QueueUsers({
  history,
  live,
  shadow,
}: {
  history?: History
  live?: Live
  shadow: boolean
}) {
  const { t, i18n } = useTranslation()
  const [sort, setSort] = useState({ index: 0, desc: true })
  const direction = sort.desc ? '\u2193' : '\u2191'
  const labels = [
    t('Running'),
    t('Waiting'),
    t('Priority slots'),
    t('Peak concurrency'),
    `${t('Mean wait')} (ms)`,
    '429',
    t('Pool queue full'),
    t('User queue full'),
    t('Timeout'),
    t('Canceled'),
    t('Store unavailable'),
    ...(shadow ? [] : ['TPS']),
  ]
  const rows = Array.from(
    new Set([
      ...Object.keys(history?.users ?? {}),
      ...Object.keys(live?.snapshot.users ?? {}),
    ]),
    (id) => {
      const current = live?.snapshot.users[id]
      const s = history?.users[id]
      const count = (key: string) => s?.counts?.[key] ?? 0
      return {
        id,
        name: live?.names[id] ?? history?.names[id] ?? `#${id}`,
        values: [
          live ? (current?.active ?? 0) : null,
          live ? (current?.waiting ?? 0) : null,
          live ? (current?.reserved ?? 0) : null,
          s?.peak,
          s?.mean,
          ...(s
            ? [
                count('pool_full') + count('user_full') + count('timeout'),
                count('pool_full'),
                count('user_full'),
                count('timeout'),
                count('canceled'),
                count('unavailable'),
              ]
            : Array<null>(6).fill(null)),
          s?.tps,
        ],
      }
    }
  ).sort((a, b) => {
    const x = a.values[sort.index],
      y = b.values[sort.index]
    if (x == null || y == null) return Number(x == null) - Number(y == null)
    return (sort.desc ? y - x : x - y) || a.name.localeCompare(b.name)
  })
  return (
    <StaticDataTable
      data={rows}
      emptyContent={t('No data')}
      getRowKey={(r) => r.id}
      columns={[
        { id: 'user', header: t('Users'), cell: (r) => r.name },
        ...labels.map((label, index) => ({
          id: String(index),
          header: (
            <button
              type='button'
              className='whitespace-nowrap'
              onClick={() =>
                setSort({ index, desc: sort.index !== index || !sort.desc })
              }
            >
              {label} {sort.index === index ? direction : '\u2195'}
            </button>
          ),
          cell: (r: (typeof rows)[number]) =>
            formatNumber(r.values[index], toIntlLocale(i18n.language)),
        })),
      ]}
    />
  )
}
