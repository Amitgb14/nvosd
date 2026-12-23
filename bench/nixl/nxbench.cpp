// Drives LMCache's real NixlConnector (PR 5745) over NIXL's RADOS plugin
// (PR 2420), the way `lmcache bench l2` does: each round issues IN_FLIGHT
// batches of KEYS objects, then waits for all of them.
// usage: nxbench CONF POOL LABEL reactor workers size_kib keys in_flight seconds [k=v ...]
#include "connector.h"
#include <poll.h>
#include <sys/resource.h>
#include <sys/mman.h>
#include <cstring>
#include <unordered_set>
using namespace lmcache::connector; using Clk=std::chrono::steady_clock;
static double secs(Clk::duration d){return std::chrono::duration<double>(d).count();}
static double cpu(){rusage r;getrusage(RUSAGE_SELF,&r);return r.ru_utime.tv_sec+r.ru_stime.tv_sec+(r.ru_utime.tv_usec+r.ru_stime.tv_usec)/1e6;}
int main(int c,char**v){
  if(c<10) return 2;
  std::string conf=v[1],pool=v[2],label=v[3]; bool reactor=atoi(v[4]); int workers=atoi(v[5]); size_t sz=atol(v[6])*1024;
  int keys=atoi(v[7]),fl=atoi(v[8]); double T=atof(v[9]);
  std::unordered_map<std::string,std::string> p{{"conf",conf},{"name","client.admin"},{"pool",pool}};
  for(int i=10;i<c;i++){std::string s=v[i];auto e=s.find('=');p[s.substr(0,e)]=s.substr(e+1);}
  size_t total=sz*keys*fl;
  char*a=(char*)mmap(0,total,PROT_READ|PROT_WRITE,MAP_PRIVATE|MAP_ANONYMOUS|MAP_POPULATE,-1,0); if(a==MAP_FAILED){perror("mmap");return 1;}
  auto word=[&](size_t obj,size_t off,uint64_t seed){return (obj*0x9E3779B97F4A7C15ull)^(off*0xD6E8FEB86659FD93ull)^seed;};
  auto fill=[&](uint64_t seed){for(size_t o=0;o<size_t(keys)*fl;o++)for(size_t x=0;x<sz;x+=8)*(uint64_t*)(a+o*sz+x)=word(o,x,seed);};
  NixlConnector n("RADOS",p,workers,(uintptr_t)a,total,4096,reactor);
  std::vector<double> lat; bool bad=false;
  auto round=[&](bool store,bool rec){
    std::unordered_map<uint64_t,Clk::time_point> pend;
    for(int f=0;f<fl;f++){std::vector<std::string>k;std::vector<void*>b;std::vector<size_t>l;
      for(int i=0;i<keys;i++){size_t o=f*keys+i;k.push_back("nxb@"+std::to_string(sz)+"@0@"+std::to_string(o));b.push_back(a+o*sz);l.push_back(sz);}
      auto t=Clk::now(); pend[store?n.submit_batch_set(k,b,l,sz):n.submit_batch_get(k,b,l,sz)]=t;}
    while(!pend.empty()){pollfd q{n.event_fd(),POLLIN,0}; if(poll(&q,1,60000)<=0){fprintf(stderr,"TIMEOUT\n");_exit(3);}
      for(auto&d:n.drain_completions()){auto it=pend.find(d.future_id); if(it==pend.end())continue;
        if(!d.ok){bad=true;fprintf(stderr,"fail: %s\n",d.error.c_str());} if(!store)for(auto r:d.result_bytes)if(!r)bad=true;
        if(rec)lat.push_back(secs(Clk::now()-it->second)*1e3); pend.erase(it);}}};
  auto phase=[&](bool store){lat.clear(); double c0=cpu();auto t0=Clk::now();int r=0; do{round(store,true);r++;}while(secs(Clk::now()-t0)<T||r<3);
    double w=secs(Clk::now()-t0),cc=cpu()-c0; std::sort(lat.begin(),lat.end());
    printf("%s,%s,%d,%d,%zu,%d,%d,%d,%.3f,%.2f,%.2f,%.2f,%s\n",label.c_str(),store?"store":"load",reactor,workers,sz/1024,keys,fl,r,
      r*(double)total/w/1e9,lat[lat.size()/2],lat[size_t((lat.size()-1)*.99)],cc/w,bad?"BAD":"ok");fflush(stdout);};
  fill(1); round(true,false); phase(true);
  fill(2); round(true,false); memset(a,0,total); round(false,false);
  for(size_t o=0;o<size_t(keys)*fl&&!bad;o++)for(size_t x=0;x<sz;x+=8)if(*(uint64_t*)(a+o*sz+x)!=word(o,x,2)){bad=true;fprintf(stderr,"DATA MISMATCH obj %zu off %zu\n",o,x);break;}
  phase(false); n.close(); return bad;
}
