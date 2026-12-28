import * as plugin from './vendor/quota/index.js'
import {mount} from './companions.js'
export const name='dart-quota'
export const inject=plugin.inject ?? []
export function apply(ctx,config){return mount(ctx,'quota',plugin,config)}
