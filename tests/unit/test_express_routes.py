"""Routes of Express applications: how routers are mounted, where handlers are, what they exchange with tables."""

from __future__ import annotations

from pathlib import Path
from textwrap import dedent

import pytest

from lineage_scanner.analysis.code.express_routes import ExpressRoutes, express_routes
from lineage_scanner.analysis.code.frontends.treesitter import TreeSitterFrontend, treesitter_available
from lineage_scanner.config import ScanConfig
from lineage_scanner.discovery.languages import Language
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.pipeline.scanner import Scanner

pytestmark = pytest.mark.skipif(not treesitter_available(Language.JAVASCRIPT), reason="needs tree-sitter")

POOL = "module.exports = { query: async () => ({ rows: [] }) };"


def _routes(**files: str) -> ExpressRoutes:
    return express_routes({_path(name): dedent(source) for name, source in files.items()})


def _path(name: str) -> str:
    """``routes__users`` is ``routes/users.js``, ``src__app_ts`` is ``src/app.ts``."""
    path = name.replace("__", "/")
    return path.removesuffix("_ts") + ".ts" if path.endswith("_ts") else f"{path}.js"


def _served(found: ExpressRoutes) -> dict[str, str]:
    return {f"{method} {route.path}": route.function for route in found.routes for method in route.methods}


def _scan(root: Path, **files: str) -> LineageGraph:
    for name, source in files.items():
        path = root / (_path(name) if name != "schema" else "schema.sql")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(dedent(source), encoding="utf-8")
    return Scanner(ScanConfig(cache=False, workers=1, infer_cooccurrence=False)).scan(root).graph


def _flows(graph: LineageGraph) -> set[tuple[str, str]]:
    return {(flow.source.name, flow.target.name) for flow in graph.flows}


def test_routers_are_mounted_across_modules() -> None:
    found = _routes(
        app="""
            const express = require('express');
            const users = require('./routes/users');
            const API = '/api';
            const app = express();
            app.use(express.json());
            app.use(`${API}/users`, (req, res, next) => next(), users);
            app.use(['/orders', '/purchases'], require('./routes/orders').orders);
            app.get('/health', (req, res) => res.json({ ok: true }));
            app.get('port');
        """,
        routes__users="""
            const { Router } = require('express');
            const router = Router();
            function show(req, res) { res.json({}); }
            router.get('/:id(\\\\d+)', show);
            router.route('/').get(show).post(show);
            module.exports = router;
        """,
        routes__orders="""
            const orders = require('express').Router();
            orders.all('/ping', (req, res) => res.end());
            module.exports = { orders };
        """,
    )
    ping = {f"{m} /{p}/ping": "routes.orders.js.<lambda:3>" for p in ("orders", "purchases")
            for m in ("GET", "POST", "PUT", "PATCH", "DELETE")}  # fmt: skip
    assert _served(found) == {
        "GET /health": "app.js.<lambda:9>",
        "GET /api/users/{id}": "routes.users.js.show",
        "GET /api/users": "routes.users.js.show",
        "POST /api/users": "routes.users.js.show",
        **ping,
    }


def test_functions_are_given_routers_and_return_them() -> None:
    found = _routes(
        app="""
            const express = require('express');
            const app = express();
            require('./legacy')(app, require('./controllers'));
            app.use('/reports', require('./reports')({ limit: 5 }));
        """,
        legacy="module.exports = (app, controllers) => { app.get('/old', wrap(controllers.api.show)); };",
        controllers="const Controllers = module.exports;\nControllers.api = require('./api');",
        api="const api = module.exports;\napi.show = async (req, res) => { res.send('x'); };",
        reports="""
            const express = require('express');
            module.exports = function create(options) {
              if (!options) return null;
              const router = express.Router();
              router.get('/:year', (req, res) => res.json([]));
              return router;
            };
        """,
        unused="module.exports = (app) => { app.get('/never', (req, res) => res.end()); };",
    )
    assert _served(found) == {
        "GET /old": "api.js.api.show",
        "GET /reports/{year}": "reports.js.module.exports.<lambda:6>",
    }


def test_typescript_classes_aliases_and_wrapped_handlers() -> None:
    found = _routes(
        src__app_ts="""
            import express, { type Application } from 'express';
            import { UserRoutes } from '@/routes';
            class Server {
              private app: Application = express();
              constructor() { this.app.use('/users', new UserRoutes().router); }
            }
        """,
        src__routes__index_ts="export { UserRoutes } from './users.js';",
        src__routes__users_ts="""
            import { Router } from 'express';
            import * as handlers from '../handlers';
            import { UserController } from '../controller';
            export class UserRoutes {
              public router = Router();
              private controller = new UserController();
              constructor() {
                this.router.get('/', handlers.list);
                this.router.delete('/:id', this.controller.remove.bind(this.controller));
              }
            }
        """,
        src__handlers_ts="""
            import asyncHandler from 'express-async-handler';
            export const list = asyncHandler(async (req: Request, res: Response) => { res.json([]); });
        """,
        src__controller_ts="""
            export class UserController { async remove(req: Request, res: Response) { res.sendStatus(204); } }
        """,
    )
    assert _served(found) == {
        "GET /users": "src.handlers.ts.list",
        "DELETE /users/{id}": "src.controller.ts.UserController.remove",
    }


def test_each_call_of_a_factory_makes_a_router_of_its_own() -> None:
    found = _routes(
        app="""
            const express = require('express');
            const { simple, Crud } = require('./simple');
            const app = express();
            const list = (req, res) => res.json([]);
            const cats = simple(list);
            cats.get('/purr', list);
            app.use('/cats', cats);
            app.use('/dogs', simple((req, res) => res.json({})));
            const one = new Crud();
            one.router.put('/only', list);
            app.use('/one', one.router);
            app.use('/two', new Crud().router);
        """,
        simple="""
            const express = require('express');
            exports.simple = (handler) => {
              const router = express.Router();
              router.get('/', handler);
              return router;
            };
            exports.Crud = class Crud {
              constructor() { this.router = express.Router(); this.router.post('/', this.create); }
              create(req, res) { res.json({}); }
            };
        """,
    )
    assert _served(found) == {
        "GET /cats/purr": "app.js.list",
        "GET /cats": "",  # each call gives another handler
        "GET /dogs": "",
        "PUT /one/only": "app.js.list",
        "POST /one": "simple.js.Crud.create",
        "POST /two": "simple.js.Crud.create",
    }


def test_values_defined_by_each_other_end() -> None:
    calls = "\n".join(f"f{i}(b, a); f{i}(a, b);" for i in range(12))
    functions = "\n".join(f"function f{i}(a, b) {{ f{(i + 1) % 12}(b, a); f{(i + 5) % 12}(a, b); }}" for i in range(12))
    found = express_routes({
        "app.js": f"const app = require('express')();\nlet a = b; let b = a;\n{functions}\n{calls}\n"
        "app.get('/x', a);\nfunction g(p, q) { f0(p, q); app.get('/y', p); }\ng(a, b);",
    })  # fmt: skip
    assert _served(found) == {"GET /x": "", "GET /y": ""}


def test_the_application_of_a_singleton() -> None:
    found = _routes(
        main="""
            const { Server } = require("./server");
            const app = Server.getInstance().app;
            app.get("/", (req, res) => res.send(""));
        """,
        server_ts="""
            import express from "express";
            export class Server {
              static instance: Server | null = null;
              app!: express.Express;
              static getInstance(): Server {
                if (Server.instance == null) { Server.instance = new Server(); }
                return Server.instance;
              }
              constructor() { this.app = express(); }
            }
        """,
    )
    assert _served(found) == {"GET /": "main.js.<lambda:4>"}


def test_what_a_handler_is_sent_and_answers() -> None:
    (route,) = _routes(
        app="""
            const app = require('express')();
            app.put('/users/:id', async (req, res) => {
              const { name, contact: { email } = {}, ...rest } = req.body;
              if (!req.body.age) return res.status(400).json({ error: 'age' });
              const page = req.query.page;
              req.body.toString();
              res.status(200).json({ id: 1, name, 'full-name': page });
            });
        """
    ).routes
    assert [f.name for f in route.parameters] == ["id", "page"]
    assert [f.name for f in route.request] == ["name", "contact", "age"]
    assert [f.name for f in route.response] == ["id", "name", "full-name"]


def test_what_is_no_route() -> None:
    found = _routes(
        client="const express = require('express'); const axios = require('axios'); axios.get('/users', cb);",
        app="const app = require('express')(); app.get('view engine'); app.get(/regex/, (req, res) => res.end());",
        app_test="const app = require('express')(); app.get('/x', (req, res) => res.end());",
        tests__server="const app = require('express')(); app.get('/fake', (req, res) => res.end());",
    )
    assert _served(found) == {"GET /x": "app_test.js.<lambda:1>"}
    assert not express_routes({"a.js": "app.get('/x', handler)"}).routes, "Express is not named"


def test_a_handler_that_is_not_of_the_code_base_serves_its_route(tmp_path: Path) -> None:
    graph = _scan(
        tmp_path, app="const cors = require('cors');\nconst app = require('express')();\napp.get('/x', cors());"
    )
    (access,) = graph.accesses
    assert (access.dataset.name, access.location.line, access.attributes["role"]) == ("x", 3, "server")


def test_rows_reach_the_response_however_they_are_awaited(tmp_path: Path) -> None:
    graph = _scan(
        tmp_path,
        pool=POOL,
        app="""
            const pool = require('./pool');
            const app = require('express')();
            app.get('/awaited', async (req, res) => {
              const { rows } = await pool.query('SELECT id FROM a');
              res.json(rows.map((row) => ({ ...row })));
            });
            app.get('/called', (req, res) => {
              pool.query('SELECT id FROM b', (err, result) => { res.send(result.rows); });
            });
            app.get('/then', (req, res) => {
              pool.query('SELECT id FROM c').then((found) => res.status(200).json(found.rows));
            });
            app.get('/local', async (req, res) => { res.json(await load()); });
            async function load() { return pool.query('SELECT id FROM d'); }
            app.get('/refused', async (req, res) => {
              const found = await pool.query('SELECT id FROM e');
              res.status(404).json(found);
            });
        """,
    )
    assert _flows(graph) == {("a", "awaited"), ("b", "called"), ("c", "then"), ("d", "local")}


def test_a_request_reaches_the_table_column_by_column(tmp_path: Path) -> None:
    graph = _scan(
        tmp_path,
        schema="CREATE TABLE users (id INT PRIMARY KEY, name TEXT, email TEXT);",
        pool=POOL,
        users="""
            const pool = require('./pool');
            exports.create = async (req, res) => {
              const { name, email } = req.body;
              const made = await pool.query('INSERT INTO users (name, email) VALUES ($1, $2)', [name, email]);
              res.status(201).json({ id: made.id });
            };
            exports.show = async (req, res) => {
              const { rows: [user] } = await pool.query('SELECT * FROM users WHERE id = $1', [req.params.id]);
              res.json({ id: user.id, name: user.name });
            };
        """,
        app="""
            const users = require('./users');
            const app = require('express')();
            app.route('/users').post(users.create);
            app.get('/users/:id', users.show);
        """,
    )
    flows = {
        (f.source.name, f.target.name): {(c.source_column, c.target_column) for c in f.columns} for f in graph.flows
    }
    assert flows == {
        ("users", "users/{id}"): {("id", "id"), ("name", "name")},
        ("users", "users"): {("name", "name"), ("email", "email")},
    }
    assert not [a for a in graph.accesses if a.detector == "endpoint.js"], "the routes say it"


def test_rows_that_choose_what_is_deleted_are_no_source(tmp_path: Path) -> None:
    graph = _scan(
        tmp_path,
        job="""
            async function clean(db) {
              const ids = await db.query('SELECT id FROM users');
              await db.query(`DELETE FROM posts WHERE user_id IN (${ids})`);
              await db.query(`INSERT INTO gone (id) VALUES (${ids})`);
            }
        """,
    )
    assert _flows(graph) == {("users", "gone")}


def test_moving_a_mount_reads_the_handlers_again(tmp_path: Path) -> None:
    (tmp_path / "app.js").write_text("const app = require('express')();\napp.use('/v1', require('./users'));\n")
    (tmp_path / "users.js").write_text(
        "const router = require('express').Router();\nrouter.get('/users', (req, res) => res.json([]));\n"
        "module.exports = router;\n"
    )
    config = ScanConfig(cache=True, cache_dir=tmp_path / ".cache", workers=1)

    def served() -> set[str]:
        return {a.dataset.name for a in Scanner(config).scan(tmp_path).graph.accesses}

    assert served() == {"v1/users"}
    (tmp_path / "app.js").write_text("const app = require('express')();\napp.use('/v2', require('./users'));\n")
    assert served() == {"v2/users"}


def test_functions_have_parameters_and_returns() -> None:
    source = """
        const load = async ({ id }, limit = 5, ...rest) => find(id);
        function list(rows) { return rows.map((r) => { return r.id; }); }
    """
    model = TreeSitterFrontend(Language.TYPESCRIPT).parse(dedent(source), "a.ts")
    assert [(f.scope, f.params) for f in model.functions] == [
        ("load", ("{ id }", "limit", "rest")),
        ("list", ("rows",)),
    ]
    assert [r.scope for r in model.returns] == ["load", "list"]
