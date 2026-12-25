//! Middleware chain building — mirrors `teamspeak-js/src/core/middleware.ts`.

use crate::core::types::{
    CommandHandler, CommandMiddleware, EventHandler, EventMiddleware, LineMiddleware, LineSender,
    TypedCommandHandler, TypedCommandMiddleware,
};

/// Compose legacy raw-string command middlewares (outermost first).
pub fn build_command_chain(
    middlewares: &[Box<dyn CommandMiddleware>],
    base: CommandHandler,
) -> CommandHandler {
    let mut chain = base;
    for mw in middlewares.iter().rev() {
        chain = mw.wrap(chain);
    }
    chain
}

/// Compose typed `CommandRequest` middlewares (outermost first), matching JS `buildCommandChain`.
pub fn build_typed_command_chain(
    middlewares: &[Box<dyn TypedCommandMiddleware>],
    base: TypedCommandHandler,
) -> TypedCommandHandler {
    let mut chain = base;
    for mw in middlewares.iter().rev() {
        chain = mw.wrap(chain);
    }
    chain
}

/// Compose encoded-line middlewares (outermost first), matching JS `buildLineChain`.
pub fn build_line_chain(middlewares: &[Box<dyn LineMiddleware>], base: LineSender) -> LineSender {
    let mut chain = base;
    for mw in middlewares.iter().rev() {
        chain = mw.wrap(chain);
    }
    chain
}

/// Compose event middlewares (outermost first).
pub fn build_event_chain(
    middlewares: &[Box<dyn EventMiddleware>],
    base: EventHandler,
) -> EventHandler {
    let mut chain = base;
    for mw in middlewares.iter().rev() {
        chain = mw.wrap(chain);
    }
    chain
}
