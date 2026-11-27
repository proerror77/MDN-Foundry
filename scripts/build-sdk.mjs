import {execFileSync} from 'node:child_process';
import {cpSync,rmSync} from 'node:fs';
rmSync('dist/foundry-sdk',{recursive:true,force:true});
execFileSync('node_modules/.bin/tsc',['-p','tsconfig.sdk.json'],{stdio:'inherit'});
cpSync('packages/sdk/package.json','dist/foundry-sdk/package.json');
