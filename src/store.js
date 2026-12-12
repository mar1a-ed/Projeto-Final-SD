const crypto = require('node:crypto')

const TTL_MS = Number(process.env.SESSION_TTL_MS ?? 30 * 60 * 1000);
const MAX_REQUESTS = 50;

const sessions = new Map();
const locks = new Map();

const hooks = {
    onCommit: async(session) => {}
};

class HttpError extends Error{
    constructor(status, code, extra = {}){
        super(code);
        this.status = status;
        this.payload = { error: code, ...extra};
    }
}

const isExpired = (s) => Date.parse(s.expires_at) <= Date.now();
const newExpiry = () => new Date(Date.now() + TTL_MS).toISOString();

function get(id){
    const s = sessions.get(id);

    if(!s){
        return null;
    }

    if(isExpired(s)){
        sessions.delete(id);
        return null;
    }

    return s;
}

function withLock(id, fn){
    const result = (locks.get(id) ?? Promise.resolve()).then(fn);
    const tail = result.catch(() => {}).then(() => {
        if(locks.get(id) === tail){
            locks.delete(id);
        }
    });

    locks.set(id, tail);
    
    return result;
}

async function create(leaderId){
    const session = {
        session_id: `sess-${crypto.randomBytes(8).toString('hex')}`,
        version: 1,
        leader_id: leaderId,
        last_request_id: null,
        processed_requests: [],
        expires_at: newExpiry(),
        data: {
            items: []
        },
    };

    await hooks.onCommit(session);
    sessions.set(session.session_id, session);

    return session;
}

function mutate(id, { requestId, expectedVersion, leaderId }, change){
    return withLock(id, async() => {
        const current = get(id);

        if(!current){
            throw new HttpError(404, 'session_not_found');
        }

        if(current.processed_requests.includes(requestId)){
            return current;
        }

        if(expectedVersion !== undefined && expectedVersion !== current.version){
            throw new HttpError(409, 'version_conflict', { current_version: current.version });
        }

        const next = structuredClone(current);
        change(next.data);
        next.version += 1;
        next.leader_id = leaderId;
        next.last_request_id = requestId;
        next.processed_requests = [...next.processed_requests, requestId].slice(-MAX_REQUESTS);
        next.expires_at = newExpiry();

        await hooks.onCommit(next);
        sessions.set(id, next);

        return next;
    });
}

function applyReplica(session){
    if(isExpired(session)){
        sessions.delete(session.session_id);
        return false;
    }

    const current = sessions.get(session.session_id);

    if(current && session.version <= current.version){
        return false;
    }

    sessions.set(session.session_id, structuredClone(session));
    return true;
}



const all = () => [...sessions.values()];

setInterval(() => {
    for(const [id, s] of sessions){
        if(isExpired(s)){
            sessions.delete(id);
        }
    }
}, 5000).unref();

module.exports = { create, get, mutate, applyReplica, all, hooks, HttpError };