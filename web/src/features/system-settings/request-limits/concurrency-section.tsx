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
import { Link } from '@tanstack/react-router'
import { useRef, useState } from 'react'
import { useTranslation } from 'react-i18next'
import { z } from 'zod'

import { MultiSelect } from '@/components/multi-select'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { getChannels } from '@/features/channels/api'
import { requireServerSuccess } from '@/lib/server-error-message'

import { SettingsPageFormActions } from '../components/settings-page-context'
import { SettingsSection } from '../components/settings-section'
import { useUpdateOption } from '../hooks/use-update-option'

const poolSchema = z.object({
  name: z.string(),
  models: z.array(z.string()).default([]),
  channels: z.array(z.number().int().positive()).optional(),
  mode: z.enum(['off', 'shadow', 'enforce']),
  target: z.number(),
  limit: z.number(),
  reserve: z.number(),
  max_queue: z.number(),
  per_user: z.number(),
  wait_seconds: z.number(),
})
type Pool = z.infer<typeof poolSchema>
const initial: Pool = {
  name: '',
  models: [],
  mode: 'shadow',
  target: 16,
  limit: 24,
  reserve: 2,
  max_queue: 64,
  per_user: 8,
  wait_seconds: 10,
}
function parse(value: string) {
  try {
    return z.array(poolSchema).parse(JSON.parse(value))
  } catch {
    return null
  }
}
async function channelOptions() {
  const options: { value: string; label: string }[] = []
  for (let page = 1; ; page++) {
    const { data } = requireServerSuccess(
      await getChannels({
        p: page,
        page_size: 100,
        id_sort: true,
        tag_mode: false,
      })
    )
    if (!data?.items.length) break
    for (const channel of data.items) {
      options.push({
        value: String(channel.id),
        label: `#${channel.id} · ${channel.name}`,
      })
    }
    if (options.length >= data.total) break
  }
  return options
}

export function ConcurrencySection({ value }: { value: string }) {
  const { t } = useTranslation()
  const update = useUpdateOption()
  const original = parse(value)
  const [pools, setPools] = useState(
    () => original?.map((p, id) => ({ ...p, id })) ?? null
  )
  const nextId = useRef(original?.length ?? 0)
  const channels = useQuery({
    queryKey: ['concurrency-channel-options'],
    queryFn: channelOptions,
    enabled: !!pools?.some((p) => p.channels !== undefined),
  })
  if (!pools) {
    return (
      <p role='alert'>
        {t('Invalid JSON format or values out of allowed range')}
      </p>
    )
  }
  const patch = (i: number, v: Partial<Pool>) =>
    setPools(pools.map((p, k) => (i === k ? { ...p, ...v } : p)))
  const fields = [
    ['target', t('Target concurrency'), 1, 256],
    ['limit', t('Hard concurrency limit'), 1, 256],
    ['reserve', t('Priority slots per user'), 0, 256],
    ['max_queue', t('Queue capacity'), 1, 256],
    ['per_user', t('Queue limit per user'), 1, 256],
    ['wait_seconds', t('Maximum wait (seconds)'), 1, 60],
  ] as const
  const models = pools.flatMap((p) => p.models.map((m) => m.trim()))
  const ids = pools.flatMap((p) => p.channels ?? [])
  const duplicate =
    new Set(ids).size !== ids.length ||
    new Set(models).size !== models.length ||
    new Set(pools.map((p) => p.name)).size !== pools.length
  const invalid =
    duplicate ||
    pools.some(
      (p) =>
        (p.channels !== undefined
          ? !p.channels.length || p.models.length > 0
          : !p.models.length) ||
        (p.channels ?? p.models).length > 128 ||
        p.models.some((m) => !m.trim() || m.trim().length > 256) ||
        !/^[a-zA-Z0-9_-]{1,48}$/.test(p.name) ||
        p.limit < p.target ||
        p.reserve > p.target ||
        p.per_user > p.max_queue ||
        fields.some(
          ([key, , min, max]) =>
            !Number.isInteger(p[key]) || p[key] < min || p[key] > max
        )
    )
  const save = () => {
    if (!invalid) {
      update.mutate({
        key: 'ModelConcurrencyPools',
        value: JSON.stringify(
          pools.map((p) => ({
            ...poolSchema.parse(p),
            models: p.models.map((m) => m.trim()),
          }))
        ),
      })
    }
  }
  return (
    <SettingsSection title={t('Fair concurrency')}>
      <Link
        to='/usage-logs/concurrency'
        className='text-primary text-sm underline underline-offset-4'
      >
        {t('View concurrency metrics')}
      </Link>
      <SettingsPageFormActions
        onSave={save}
        onReset={() =>
          setPools(original?.map((p, id) => ({ ...p, id })) ?? null)
        }
        isSaving={update.isPending}
        isSaveDisabled={
          invalid ||
          (!invalid &&
            JSON.stringify(pools.map((p) => poolSchema.parse(p))) ===
              JSON.stringify(original))
        }
      />
      <p className='text-muted-foreground text-sm'>
        {t(
          'Pool members share slots. Above the target, users below their priority threshold can start requests up to the hard limit. Active requests continue.'
        )}
      </p>
      <p className='text-muted-foreground text-sm'>
        {t(
          'Shadow mode logs simulated waits without delaying requests. Enabled channel pools override model pools, including in shadow mode. Disabled channel pools fall back to the model pool.'
        )}
      </p>
      {pools.map((p, i) => (
        <fieldset
          key={p.id}
          className='space-y-4 rounded-lg border p-4'
          disabled={update.isPending}
        >
          <div className='flex flex-wrap items-center gap-2'>
            {(['off', 'shadow', 'enforce'] as const).map((mode, k) => (
              <Button
                type='button'
                key={mode}
                size='sm'
                variant={p.mode === mode ? 'default' : 'outline'}
                aria-pressed={p.mode === mode}
                onClick={() => patch(i, { mode })}
              >
                {[t('Disabled'), t('Shadow mode'), t('Enforce')][k]}
              </Button>
            ))}
            <Button
              type='button'
              variant='ghost'
              size='sm'
              className='text-destructive ms-auto'
              onClick={() => setPools(pools.filter((_, j) => i !== j))}
            >
              {t('Remove pool')}
            </Button>
          </div>
          <div
            className='flex flex-wrap items-center gap-2'
            role='group'
            aria-label={t('Scope')}
          >
            <span className='text-sm'>{t('Scope')}</span>
            {[t('Models'), t('Channels')].map((label, k) => (
              <Button
                type='button'
                key={label}
                size='sm'
                variant={Number(!!p.channels) === k ? 'default' : 'outline'}
                aria-pressed={Number(!!p.channels) === k}
                onClick={() => {
                  if (Number(!!p.channels) !== k) {
                    patch(i, { models: [], channels: k ? [] : undefined })
                  }
                }}
              >
                {label}
              </Button>
            ))}
          </div>
          <div className='grid gap-4 sm:grid-cols-2'>
            <label className='space-y-2 text-sm'>
              <span>{t('Pool name')}</span>
              <Input
                value={p.name}
                placeholder='shared-1'
                maxLength={48}
                onChange={(e) => patch(i, { name: e.target.value })}
              />
            </label>
            {p.channels ? (
              <div className='space-y-2 text-sm'>
                <label htmlFor={`pool-channels-${p.id}`}>{t('Channels')}</label>
                <MultiSelect
                  id={`pool-channels-${p.id}`}
                  allowCreate={false}
                  options={channels.data ?? []}
                  selected={p.channels.map(String)}
                  disabled={update.isPending || channels.isLoading}
                  placeholder={
                    channels.isLoading ? t('Loading...') : t('Channels')
                  }
                  onChange={(values) =>
                    patch(i, { channels: values.map(Number) })
                  }
                />
                {channels.isError && (
                  <Button
                    type='button'
                    variant='outline'
                    onClick={() => void channels.refetch()}
                  >
                    {t('Retry')}
                  </Button>
                )}
              </div>
            ) : (
              <label className='space-y-2 text-sm'>
                <span>{t('Model names (comma-separated)')}</span>
                <Input
                  value={p.models.join(',')}
                  placeholder='model-a, model-b'
                  onChange={(e) =>
                    patch(i, { models: e.target.value.split(',') })
                  }
                />
              </label>
            )}
            {fields.map(([key, label, min, max]) => (
              <label key={key} className='space-y-2 text-sm'>
                <span>{label}</span>
                <Input
                  type='number'
                  min={min}
                  max={max}
                  value={Number.isNaN(p[key]) ? '' : p[key]}
                  onChange={(e) => patch(i, { [key]: e.target.valueAsNumber })}
                />
              </label>
            ))}
          </div>
          {p.limit < p.target ||
          p.reserve > p.target ||
          p.per_user > p.max_queue ? (
            <p role='alert' className='text-destructive text-sm'>
              {t(
                'Priority must not exceed target, target must not exceed the hard limit, and per-user queues must fit the pool queue.'
              )}
            </p>
          ) : null}
        </fieldset>
      ))}
      {invalid && (
        <p role='alert' className='text-destructive text-sm'>
          {t(
            'Use unique pool names, model names and channel IDs. Select 1 to 128 members per pool. Pool names accept letters, digits, underscores and hyphens. Check all numeric ranges.'
          )}
        </p>
      )}
      <Button
        type='button'
        variant='outline'
        className='self-start'
        disabled={pools.length >= 32 || update.isPending}
        onClick={() =>
          setPools([...pools, { ...initial, id: nextId.current++ }])
        }
      >
        {t('Add concurrency pool')}
      </Button>
    </SettingsSection>
  )
}
