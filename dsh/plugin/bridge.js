import * as plugin from './vendor/bridge/index.js'
import {mount} from './companions.js'
export const name='dart-bridge'
export const inject=plugin.inject ?? []
export function apply(ctx,config){return mount(ctx,'bridge',plugin,config)}
