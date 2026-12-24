import { useState, useEffect, useRef } from 'react'
import { MessageCircle, Trash2, Reply, X, Send, ChevronDown } from 'lucide-react'
import { api, failure, HttpError, type Page, type Comment, type Session } from './api'

type Pending = { key: string; content: string; reply?: Pick<Comment, 'id' | 'uid'> }
const prefix = 'webook.pending-comment:'

function restore(slot: string): Pending | undefined {
  try {
    const d = JSON.parse(sessionStorage.getItem(slot) || 'null')
    if (
      typeof d?.content === 'string' &&
      /^[0-9a-f-]{36}$/.test(d.key) &&
      (!d.reply || (Number.isSafeInteger(d.reply.id) && Number.isSafeInteger(d.reply.uid)))
    )
      return d
  } catch {
    /* session storage can be disabled */
  }
}

export function clearCommentDrafts() {
  try {
    for (const k of Object.keys(sessionStorage)) if (k.startsWith(prefix)) sessionStorage.removeItem(k)
  } catch {
    /* session storage can be disabled */
  }
}

export function Discussion({ path, user }: { path: string; user: Session }) {
  const [page, setPage] = useState<Page>()
  const slot = prefix + user.uid + ':' + path
  const [pending, setPending] = useState<Pending | undefined>(() => restore(slot))
  const [text, setText] = useState(pending?.content ?? '')
  const [reply, setReply] = useState<Pending['reply']>(pending?.reply)
  const posting = useRef(false)
  const [sending, setSending] = useState(false)
  const [receipt, setReceipt] = useState('')
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const input = useRef<HTMLTextAreaElement>(null)
  const url = path + '/comments'
  async function load(before = 0) {
    setBusy(true)
    setError('')
    try {
      const p = await api<Page>(url + '?before=' + before, user.token)
      setPage((old) => (before && old ? { ...p, items: [...old.items, ...p.items] } : p))
    } catch (e) {
      setError(failure(e))
    } finally {
      setBusy(false)
    }
  }
  useEffect(() => {
    void load()
  }, [url, user.token])
  function forget(d: Pending) {
    try {
      if (restore(slot)?.key === d.key) sessionStorage.removeItem(slot)
    } catch {
      /* recovery is still possible in memory */
    }
    setPending(undefined)
  }
  async function post() {
    if (!text.trim() || busy || posting.current || !page || Array.from(text).length > 500) return
    posting.current = true
    setSending(true)
    setBusy(true)
    setError('')
    setReceipt('')
    const d: Pending = pending ?? {
      key: crypto.randomUUID(),
      content: text.trim(),
      reply: reply && { id: reply.id, uid: reply.uid },
    }
    // Persist before dispatch. The client might not receive the HTTP 201.
    setPending(d)
    let saved = true
    try {
      sessionStorage.setItem(slot, JSON.stringify(d))
    } catch {
      saved = false
    }
    try {
      const c = await api<Comment>(
        url,
        user.token,
        { content: d.content, reply_to: d.reply?.id },
        'POST',
        d.key,
      )
      forget(d)
      setText('')
      setReply(undefined)
      if (pending) {
        setReceipt('已确认发布 · 仅保留一条评论')
        // A previous acknowledgement may have been lost and the page reloaded.
        // Never increment the total from a replayed receipt.
        await load()
      } else {
        setPage((p) =>
          !p || p.items.some((item) => item.id === c.id)
            ? p
            : { ...p, total: p.total + 1, items: [c, ...p.items] },
        )
      }
    } catch (e) {
      if (e instanceof HttpError && [400, 404, 409, 410].includes(e.status)) {
        forget(d)
        if (e.status === 404) setReply(undefined)
        if (e.status === 410) {
          setText('')
          setReply(undefined)
        }
        setError(e.message)
      } else {
        setError(saved ? '' : '浏览器无法保存草稿，请在本页重试。')
      }
    } finally {
      posting.current = false
      setSending(false)
      setBusy(false)
    }
  }
  async function remove(id: number) {
    if (!confirm('确定删除这条评论吗？')) return
    setBusy(true)
    setError('')
    try {
      await api(url + '/' + id, user.token, undefined, 'DELETE')
      if (reply?.id === id) setReply(undefined)
      setPage((p) => p && { ...p, total: p.total - 1, items: p.items.filter((c) => c.id !== id) })
    } catch (e) {
      setError(failure(e))
    } finally {
      setBusy(false)
    }
  }
  const length = Array.from(text).length
  return (
    <section className="discussion" id="discussion">
      <h2>
        <MessageCircle size={22} />
        评论 {page?.total ?? ''}
      </h2>
      <form
        className="commentBox"
        onSubmit={(e) => {
          e.preventDefault()
          void post()
        }}
      >
        {reply && (
          <button type="button" disabled={!!pending} className="reply" onClick={() => setReply(undefined)}>
            回复 读者 {reply.uid}
            <X size={14} />
          </button>
        )}
        <textarea
          ref={input}
          aria-label="评论内容"
          rows={3}
          placeholder="分享你的想法…"
          value={text}
          readOnly={!!pending}
          onChange={(e) => {
            setText(e.target.value)
            setReceipt('')
          }}
        />
        {pending && !sending && (
          <div role="status" className="pendingPost">
            <strong>发布结果待确认</strong>
            <p>原请求可能已成功。用原内容重试不会重复发布。</p>
            <button
              type="button"
              disabled={busy}
              onClick={() => {
                if (!confirm('仅清除本地草稿，已发布的评论不会撤回。确定清除？')) return
                forget(pending)
                setText('')
                setReply(undefined)
                setError('')
              }}
            >
              清除本地草稿
            </button>
          </div>
        )}
        {receipt && (
          <p role="status" className="postReceipt">
            {receipt}
          </p>
        )}
        <div className="line">
          <small>{length} / 500</small>
          <button className="solid" disabled={!page || busy || !text.trim() || length > 500}>
            <Send size={15} />
            {sending ? '发布中…' : pending ? '确认并重试' : reply ? '提交回复' : '发表评论'}
          </button>
        </div>
      </form>
      {error && (
        <p role="alert">
          {error}{' '}
          <button disabled={busy} onClick={() => load()}>
            刷新评论
          </button>
        </p>
      )}
      {!page && busy && <p>正在读取评论…</p>}
      {page?.total === 0 && <p className="muted">还没有评论，来聊聊这篇文章吧。</p>}
      {page?.items.map((c) => (
        <div key={c.id} className="comment">
          <span className="avatar">{String(c.uid).slice(-2)}</span>
          <div>
            <div className="line">
              <b>
                读者 {c.uid} {user.uid === c.uid ? '· 我' : ''}
              </b>
              <small>{new Date(c.created_ms).toLocaleString('zh-CN')}</small>
            </div>
            <p>
              {c.reply_uid && <strong>回复 读者 {c.reply_uid}：</strong>}
              {c.content}
            </p>
            <div className="row">
              <button
                disabled={busy || !!pending}
                onClick={() => {
                  setReply({ id: c.id, uid: c.uid })
                  setReceipt('')
                  input.current?.focus()
                }}
              >
                <Reply size={15} />
                回复
              </button>
              {c.uid === user.uid && (
                <button disabled={busy || !!pending} onClick={() => remove(c.id)}>
                  <Trash2 size={14} />
                  删除
                </button>
              )}
            </div>
          </div>
        </div>
      ))}
      {!!page?.next && (
        <button className="more" disabled={busy} onClick={() => load(page.next)}>
          加载更多评论
          <ChevronDown size={16} />
        </button>
      )}
    </section>
  )
}
