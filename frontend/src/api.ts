export type Rank = {
  article_id: number
  title: string
  read_count: number
  like_count: number
  score: number
}
export type Ranking = { generated_at: string; stale: boolean; items: Rank[] }
export type Session = { uid: number; token: string; expires_in: number }
export type Article = {
  id: number
  title: string
  content: string
  interaction: null | { liked: boolean; like_count: number }
}
export type Comment = {
  id: number
  content: string
  uid: number
  created_ms: number
  reply_uid?: number
}
export type Page = { items: Comment[]; total: number; next: number }

export const failure = (e: unknown) => (e instanceof Error ? e.message : '网络异常，请稍后再试')
export function stored<T>(key: string, fallback: T): T {
  try {
    return JSON.parse(localStorage.getItem(key) || 'null') ?? fallback
  } catch {
    return fallback
  }
}

export class HttpError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message)
  }
}

export async function api<T>(
  path: string,
  token?: string,
  body?: unknown,
  method = body ? 'POST' : 'GET',
  requestKey?: string,
): Promise<T> {
  const headers = new Headers()
  if (token) headers.set('Authorization', 'Bearer ' + token)
  if (body) headers.set('Content-Type', 'application/json')
  if (requestKey) headers.set('Idempotency-Key', requestKey)
  let response: Response
  try {
    response = await fetch(path, {
      headers,
      method,
      body: JSON.stringify(body),
      cache: 'no-store',
      signal: AbortSignal.timeout(10000),
    })
  } catch {
    throw new Error('请求未完成，请检查连接后重试')
  }
  if (response.status === 204) return undefined as T
  const result = await response.json().catch(() => null)
  if (response.status === 401 && token) window.dispatchEvent(new CustomEvent('expired', { detail: token }))
  if (!response.ok || result?.code !== 0)
    throw new HttpError(result?.msg || '服务暂不可用，请重试', response.status)
  return result.data
}
