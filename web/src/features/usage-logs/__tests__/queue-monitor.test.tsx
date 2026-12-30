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
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
} from '@testing-library/react'
import { Fragment } from 'react'
import { afterEach, expect, it, vi } from 'vitest'

import { QueueMonitor } from '../queue-monitor'

const get = vi.hoisted(() => vi.fn())
vi.mock('@/lib/api', () => ({ api: { get } }))
vi.mock('react-i18next', () => ({
  useTranslation: () => ({ t: (s: string) => s, i18n: { language: 'en' } }),
}))
vi.mock('@/components/layout', () => ({
  SectionPageLayout: Object.assign(
    ({ children }: { children: React.ReactNode }) => children,
    { Title: Fragment, Content: Fragment }
  ),
}))

afterEach(() => {
  cleanup()
  get.mockReset()
})

it('sorts active users and never shows live enforcement data in shadow history', async () => {
  get.mockImplementation(
    async (_path: string, { params }: { params: Record<string, string> }) => {
      let data: unknown = [
        { name: 'alpha', mode: 'enforce', target: 4, limit: 8, max_queue: 10 },
      ]
      if (params.minutes) {
        data = { users: {}, names: {}, points: [], total: { counts: null } }
      } else if (params.pool) {
        data = {
          snapshot: {
            active: 3,
            waiting: 1,
            reserved: 0,
            users: {
              1: { active: 1, waiting: 1 },
              2: { active: 2, waiting: 0 },
            },
          },
          names: { 1: 'Alice', 2: 'Bob' },
        }
      }
      return { data: { success: true, data } }
    }
  )
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  render(
    <QueryClientProvider client={client}>
      <QueueMonitor />
    </QueryClientProvider>
  )
  expect(await screen.findByText('3 / 8')).toBeInTheDocument()
  fireEvent.click(screen.getByRole('tab', { name: 'Users' }))
  await screen.findByText('Bob')
  expect(screen.getAllByRole('row')[1]).toHaveTextContent('Bob')
  fireEvent.click(screen.getByRole('button', { name: /Running/ }))
  expect(screen.getAllByRole('row')[1]).toHaveTextContent('Alice')
  fireEvent.change(screen.getByRole('combobox', { name: 'Mode' }), {
    target: { value: 'shadow' },
  })
  await waitFor(() =>
    expect(screen.queryByText('Alice')).not.toBeInTheDocument()
  )
  expect(screen.getByText('History only')).toBeInTheDocument()
  expect(get).not.toHaveBeenCalledWith('/api/log/concurrency', {
    params: { pool: 'alpha', mode: 'shadow' },
  })
  client.clear()
})
