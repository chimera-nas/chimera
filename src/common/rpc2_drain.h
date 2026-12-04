// SPDX-FileCopyrightText: 2026 Chimera-NAS Project Contributors
// SPDX-License-Identifier: LGPL-2.1-only
#pragma once

/* The drain deadline passed to evpl_rpc2_thread_destroy, in milliseconds.
 *
 * evpl_rpc2_thread_destroy closes the thread's connections and keeps the loop
 * running so the application can end the server requests it still holds.  The
 * deadline bounds the whole drain.  If any request, open connection or closing
 * connection is still held when it expires, libevpl logs a report at error
 * level (the thread, the counts and up to four held requests) and aborts the
 * process.  The same report is logged at 5 seconds, still running, when the
 * deadline is longer than that.  It applies to a thread that serves no
 * requests, such as a client-only one, too. */
#define CHIMERA_RPC2_DRAIN_DEADLINE_MS 30000
