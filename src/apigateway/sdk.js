function createFactory(endpoint, methods) {
    return { newClient(config = {}) {
        const client = {};
        for (const [path, method, fields] of methods) {
            const words = (path === '/' ? ['root'] : path.match(/[a-zA-Z0-9]+/g) || ['root']);
            words.push(method.toLowerCase());
            const name = words.map((word, i) =>
                (i ? word[0].toUpperCase() : word[0].toLowerCase()) + word.slice(1)).join('');
            client[name] = async (params = {}, body, additionalParams = {}) => {
                const route = path.replace(/\{([^}]+)\}/g, (_, key) => {
                    if (params[key] == null) throw new Error('Missing parameter ' + key);
                    return encodeURIComponent(params[key]);
                });
                const url = new URL((config.invokeUrl || endpoint) + route);
                const headers = new Headers(additionalParams.headers);
                if (config.apiKey) headers.set('x-api-key', config.apiKey);
                const query = {...additionalParams.queryParams};
                for (const [key, required] of Object.entries(fields || {})) {
                    const [, , location, ...rest] = key.split('.');
                    const param = rest.join('.');
                    if (params[param] == null) {
                        if (required) throw new Error('Missing parameter ' + param);
                        continue;
                    }
                    if (location === 'querystring') query[param] = params[param];
                    if (location === 'header') headers.set(param, params[param]);
                }
                for (const [key, values] of Object.entries(query)) {
                    for (const value of [].concat(values)) url.searchParams.append(key, value);
                }
                const options = {method, headers};
                if (body != null && !['GET','HEAD'].includes(method)) {
                    if (!headers.has('content-type')) headers.set('content-type', 'application/json');
                    options.body = typeof body === 'string' ? body : JSON.stringify(body);
                }
                const response = await fetch(url, options);
                const data = await response.text();
                const result = {
                    status: response.status,
                    headers: Object.fromEntries(response.headers),
                    data: data && response.headers.get('content-type')?.includes('json') ? JSON.parse(data) : data
                };
                if (!response.ok) throw result;
                return result;
            };
        }
        return client;
    }};
}
