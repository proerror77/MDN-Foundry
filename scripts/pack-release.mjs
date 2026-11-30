import {execFileSync} from 'node:child_process';
import {createHash} from 'node:crypto';
import {cpSync,mkdirSync,readFileSync,writeFileSync} from 'node:fs';
import {resolve} from 'node:path';
const dir = resolve('dist/packs'); mkdirSync(dir,{recursive:true});
const {name,version,dependencies,engines} = JSON.parse(readFileSync('package.json'));
const sdkPackage = JSON.parse(readFileSync('packages/sdk/package.json'));
if (sdkPackage.version !== version) {
  throw new Error(`Version mismatch: root package.json is ${version} but packages/sdk/package.json is ${sdkPackage.version}`);
}
writeFileSync('dist/engine/package.json',JSON.stringify({name,version,type:'module',dependencies,engines})+'\n');
mkdirSync('dist/engine/deployment', {recursive:true});
for (const file of ['deploy.mjs','fleet.mjs','fleet-report.mjs','eigos-ssh','eigos-rollout','config.example.json']) {
  cpSync('deployment/'+file, 'dist/engine/deployment/'+file);
}
cpSync('deployment/kubernetes','dist/engine/deployment/kubernetes',{recursive:true});
cpSync('docs/deployment.md','dist/engine/deployment/README.md');
const artifacts = {};
for(const cwd of ['dist/engine','dist/foundry-sdk']){
  cpSync('LICENSE',resolve(cwd,'LICENSE'));
  const file=execFileSync('npm',['pack','--silent','--ignore-scripts','--pack-destination',dir],{cwd,encoding:'utf8'}).trim();
  artifacts[file]=createHash('sha256').update(readFileSync(resolve(dir,file))).digest('hex');
}
const native = 'mdn-foundry-native-src-'+version+'.tar.gz';
execFileSync('git',['archive','--format=tar.gz','--output',resolve(dir,native),'HEAD','LICENSE','kernel','function-host']);
artifacts[native]=createHash('sha256').update(readFileSync(resolve(dir,native))).digest('hex');
writeFileSync(resolve(dir,'manifest.json'),JSON.stringify({version,source:execFileSync('git',['rev-parse','HEAD'],{encoding:'utf8'}).trim(),artifacts},null,2)+'\n');
