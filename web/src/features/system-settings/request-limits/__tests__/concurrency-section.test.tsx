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
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import {
  createMemoryHistory,
  createRootRoute,
  createRouter,
  RouterProvider,
} from '@tanstack/react-router'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState } from 'react'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'

import { api } from '@/lib/api'

import { SettingsPageProvider } from '../../components/settings-page-context'
import { ConcurrencySection } from '../concurrency-section'

function Fixture() {
  const [container, setContainer] = useState<HTMLDivElement | null>(null)
  return (
    <>
      <div ref={setContainer} />
      <SettingsPageProvider actionsContainer={container}>
        <ConcurrencySection value='[]' />
      </SettingsPageProvider>
    </>
  )
}
function renderSettings() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  })
  const router = createRouter({
    routeTree: createRootRoute({ component: Fixture }),
    history: createMemoryHistory({ initialEntries: ['/'] }),
  })
  render(
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  )
}

beforeEach(() => {
  vi.spyOn(api, 'put').mockResolvedValue({ data: { success: true } })
})

afterEach(() => vi.restoreAllMocks())

test('a pool starts in shadow mode and saves only validated pool settings', async () => {
  const user = userEvent.setup()
  renderSettings()
  await user.click(
    await screen.findByRole('button', { name: 'Add concurrency pool' })
  )
  expect(
    screen.getByRole('link', { name: 'View concurrency metrics' })
  ).toHaveAttribute('href', '/usage-logs/concurrency')
  const save = screen.getByRole('button', { name: 'Save Changes' })
  expect(save).toBeDisabled()
  expect(screen.getByRole('button', { name: 'Shadow mode' })).toHaveAttribute(
    'aria-pressed',
    'true'
  )
  await user.type(screen.getByLabelText('Pool name'), 'demo')
  const models = screen.getByLabelText('Model names (comma-separated)')
  await user.type(models, 'a, a')
  expect(save).toBeDisabled()
  await user.clear(models)
  await user.type(models, 'a, b')
  const limit = screen.getByRole('spinbutton', {
    name: 'Hard concurrency limit',
  })
  await user.clear(limit)
  await user.type(limit, '1')
  expect(save).toBeDisabled()
  await user.type(limit, '8')
  await user.click(screen.getByRole('button', { name: 'Enforce' }))
  await user.click(save)
  await waitFor(() =>
    expect(api.put).toHaveBeenCalledWith('/api/option/', {
      key: 'ModelConcurrencyPools',
      value: JSON.stringify([
        {
          name: 'demo',
          models: ['a', 'b'],
          mode: 'enforce',
          target: 16,
          limit: 18,
          reserve: 2,
          max_queue: 64,
          per_user: 8,
          wait_seconds: 10,
        },
      ]),
    })
  )
})

test('a channel pool saves IDs across pages and excludes model names', async () => {
  const user = userEvent.setup()
  vi.spyOn(api, 'get')
    .mockResolvedValueOnce({
      data: {
        success: true,
        data: { items: [{ id: 41, name: 'Alpha' }], total: 2 },
      },
    })
    .mockResolvedValueOnce({
      data: {
        success: true,
        data: { items: [{ id: 42, name: 'Beta' }], total: 2 },
      },
    })
  renderSettings()
  await user.click(
    await screen.findByRole('button', { name: 'Add concurrency pool' })
  )
  await user.type(screen.getByLabelText('Pool name'), 'backend')
  await user.type(screen.getByLabelText('Model names (comma-separated)'), 'old')
  await user.click(screen.getByRole('button', { name: 'Channels' }))
  const save = screen.getByRole('button', { name: 'Save Changes' })
  expect(save).toBeDisabled()
  const input = screen.getByRole('combobox')
  await waitFor(() => expect(input).toBeEnabled())
  await user.click(input)
  await user.click(await screen.findByRole('option', { name: /Alpha/ }))
  await user.click(input)
  await user.click(await screen.findByRole('option', { name: /Beta/ }))
  await user.keyboard('{Escape}')
  await user.click(save)
  await waitFor(() => expect(api.put).toHaveBeenCalled())
  const payload = vi.mocked(api.put).mock.calls[0][1] as { value: string }
  expect(JSON.parse(payload.value)).toMatchObject([
    { mode: 'shadow', models: [], channels: [41, 42] },
  ])
})
